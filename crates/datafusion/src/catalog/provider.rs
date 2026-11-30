// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::common::TableReference;
use datafusion::error::Result;
use datafusion::prelude::SessionConfig;
use futures::future::try_join_all;
use iceberg::{Catalog, NamespaceIdent, SessionCatalog, SessionContext};

use super::query::resolve_query_schemas;
use super::schema::IcebergSchemaProvider;
use super::session_bound::SessionBoundCatalog;
use crate::to_datafusion_error;

/// Provides an interface to manage and access multiple schemas
/// within an Iceberg [`Catalog`].
///
/// Acts as a centralized catalog provider that aggregates
/// multiple [`SchemaProvider`], each associated with distinct namespaces.
#[derive(Debug)]
pub struct IcebergCatalogProvider {
    /// A `HashMap` where keys are namespace names
    /// and values are dynamic references to objects implementing the
    /// [`SchemaProvider`] trait.
    schemas: HashMap<String, Arc<dyn SchemaProvider>>,
}

impl IcebergCatalogProvider {
    /// Asynchronously tries to construct a new [`IcebergCatalogProvider`]
    /// using the given client to fetch and initialize schema providers for
    /// each namespace in the Iceberg [`Catalog`].
    ///
    /// This method retrieves the list of namespace names
    /// attempts to create a schema provider for each namespace, and
    /// collects these providers into a `HashMap`.
    pub async fn try_new(client: Arc<dyn Catalog>) -> Result<Self> {
        // TODO:
        // Schemas and providers should be cached and evicted based on time
        // As of right now; schemas might become stale.
        let schema_names: Vec<_> = client
            .list_namespaces(None)
            .await
            .map_err(to_datafusion_error)?
            .iter()
            .flat_map(|ns| ns.as_ref().clone())
            .collect();

        let providers = try_join_all(
            schema_names
                .iter()
                .map(|name| {
                    IcebergSchemaProvider::try_new(
                        client.clone(),
                        NamespaceIdent::new(name.clone()),
                    )
                })
                .collect::<Vec<_>>(),
        )
        .await?;

        let schemas: HashMap<String, Arc<dyn SchemaProvider>> = schema_names
            .into_iter()
            .zip(providers)
            .map(|(name, provider)| {
                let provider = Arc::new(provider) as Arc<dyn SchemaProvider>;
                (name, provider)
            })
            .collect();

        Ok(IcebergCatalogProvider { schemas })
    }

    /// Creates a provider that uses a fixed Iceberg session context.
    ///
    /// All catalog operations, including discovery during construction and
    /// operations on the resulting table providers, use the supplied context.
    /// Use a separate provider for each authorization context.
    pub async fn try_new_with_session_catalog(
        catalog: Arc<dyn SessionCatalog>,
        context: SessionContext,
    ) -> Result<Self> {
        Self::try_new(Arc::new(SessionBoundCatalog::new(catalog, context))).await
    }

    /// Resolves the referenced tables in one catalog for a single read query.
    ///
    /// The application supplies a trusted Iceberg [`SessionContext`] through
    /// [`SessionConfig::with_extension`]. Reuse its session ID only for the same
    /// authorization context. Each DataFusion schema name maps to a single
    /// Iceberg namespace component. Ordinary and metadata table references
    /// share the loaded table for schema resolution and scanning.
    ///
    /// Register the result in a query-local DataFusion session before planning
    /// the statement. Resolve again for each query to pick up metadata changes.
    /// The provider is read-only.
    ///
    /// # Errors
    ///
    /// Returns an error if the context extension is missing, a metadata table
    /// suffix is invalid, or a referenced table cannot be loaded or converted.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use datafusion::arrow::record_batch::RecordBatch;
    /// # use datafusion::error::Result;
    /// use datafusion::prelude::{SessionConfig, SessionContext};
    /// use iceberg::{SessionCatalog, SessionContext as IcebergSessionContext};
    /// use iceberg_datafusion::IcebergCatalogProvider;
    /// use std::sync::Arc;
    ///
    /// async fn read_orders(
    ///     catalog: Arc<dyn SessionCatalog>,
    ///     authenticated_context: IcebergSessionContext,
    /// ) -> Result<Vec<RecordBatch>> {
    ///     let config = SessionConfig::new().with_extension(Arc::new(authenticated_context));
    ///     let ctx = SessionContext::new_with_config(config);
    ///     let state = ctx.state();
    ///     let dialect = state.config().options().sql_parser.dialect;
    ///     let statement = state.sql_to_statement("SELECT * FROM iceberg.sales.orders", &dialect)?;
    ///     let references = state.resolve_table_references(&statement)?;
    ///     let provider = IcebergCatalogProvider::resolve_for_query(
    ///         catalog.as_ref(), "iceberg", &references, state.config(),
    ///     ).await?;
    ///     ctx.register_catalog("iceberg", Arc::new(provider));
    ///     let plan = ctx.state().statement_to_plan(statement).await?;
    ///     ctx.execute_logical_plan(plan).await?.collect().await
    /// }
    /// ```
    pub async fn resolve_for_query(
        catalog: &dyn SessionCatalog,
        catalog_name: &str,
        references: &[TableReference],
        config: &SessionConfig,
    ) -> Result<Self> {
        let schemas =
            resolve_query_schemas(catalog, catalog_name, references, config).await?;
        Ok(Self { schemas })
    }
}

impl CatalogProvider for IcebergCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        self.schemas.keys().cloned().collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.schemas.get(name).cloned()
    }
}
