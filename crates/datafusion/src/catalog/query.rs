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

use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, TableProvider};
use datafusion::common::{TableReference, config_datafusion_err, plan_datafusion_err};
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionConfig;
use futures::future::try_join_all;
use iceberg::inspect::MetadataTableType;
use iceberg::{NamespaceIdent, SessionCatalog, SessionContext, TableIdent};

use crate::IcebergStaticTableProvider;
use crate::metadata::table::IcebergMetadataTableProvider;
use crate::to_datafusion_error;

pub(super) async fn resolve_query_schemas(
    catalog: &dyn SessionCatalog,
    catalog_name: &str,
    references: &[TableReference],
    config: &SessionConfig,
) -> Result<HashMap<String, Arc<dyn SchemaProvider>>> {
    let context = config.get_extension::<SessionContext>().ok_or_else(|| {
        config_datafusion_err!(
            "Iceberg query resolution requires a SessionContext extension"
        )
    })?;
    let defaults = &config.options().catalog;

    // Group ordinary and metadata references to the same Iceberg table so they
    // share a single load and use the same schema and snapshot.
    let mut referenced_tables = HashMap::<_, HashMap<_, _>>::new();
    for reference in references {
        let reference = reference
            .clone()
            .resolve(&defaults.default_catalog, &defaults.default_schema);
        if reference.catalog.as_ref() != catalog_name {
            continue;
        }

        let (table_name, metadata_type) = match reference.table.split_once('$') {
            Some((table_name, suffix)) => {
                let metadata_type = MetadataTableType::try_from(suffix)
                    .map_err(|error| plan_datafusion_err!("{error}"))?;
                (table_name, Some(metadata_type))
            }
            None => (reference.table.as_ref(), None),
        };
        referenced_tables
            .entry((reference.schema, table_name.to_string()))
            .or_default()
            .insert(reference.table, metadata_type);
    }

    let loads = referenced_tables
        .into_iter()
        .map(|((schema, table_name), names)| {
            let context = context.as_ref();
            async move {
                let ident =
                    TableIdent::new(NamespaceIdent::new(schema.to_string()), table_name);
                let table = catalog
                    .load_table(context, &ident)
                    .await
                    .map_err(to_datafusion_error)?;
                Ok::<_, DataFusionError>((schema, table, names))
            }
        });

    let mut schemas = HashMap::<String, ResolvedQuerySchema>::new();
    for (schema_name, table, names) in try_join_all(loads).await? {
        let schema = schemas.entry(schema_name.to_string()).or_default();
        for (name, metadata_type) in names {
            let provider: Arc<dyn TableProvider> = match metadata_type {
                Some(metadata_type) => Arc::new(IcebergMetadataTableProvider::try_new(
                    table.clone(),
                    metadata_type,
                )?),
                None => Arc::new(IcebergStaticTableProvider::try_new_from_table(
                    table.clone(),
                )?),
            };
            schema.tables.insert(name, provider);
        }
    }

    Ok(schemas
        .into_iter()
        .map(|(name, schema)| (name, Arc::new(schema) as Arc<dyn SchemaProvider>))
        .collect())
}

#[derive(Debug, Default)]
struct ResolvedQuerySchema {
    tables: HashMap<Arc<str>, Arc<dyn TableProvider>>,
}

#[async_trait]
impl SchemaProvider for ResolvedQuerySchema {
    fn table_names(&self) -> Vec<String> {
        self.tables.keys().map(ToString::to_string).collect()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        Ok(self.tables.get(name).cloned())
    }

    fn table_exist(&self, name: &str) -> bool {
        self.tables.contains_key(name)
    }
}
