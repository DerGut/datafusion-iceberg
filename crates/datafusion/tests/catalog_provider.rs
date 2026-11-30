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

//! The catalog and schema providers, and the schema of what they scan.

use std::collections::HashMap;
use std::error::Error;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, AsArray, Int32Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema as ArrowSchema};
use datafusion::common::TableReference;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::context::SessionContext;
use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use datafusion::prelude::SessionConfig;
use iceberg::sensitive::SensitiveString;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::{
    Catalog, Error as IcebergError, ErrorKind, Namespace, NamespaceIdent,
    Result as IcebergResult, SessionCatalog, SessionContext as IcebergSessionContext,
    TableCommit, TableCreation, TableIdent,
};
use iceberg_datafusion::{
    IcebergCatalogProvider, IcebergDataFusionConfig, from_datafusion_error,
};
use iceberg_datafusion_test_tools::FixtureCatalog;

/// The schema of the tables here: `foo1 INT NOT NULL, foo2 STRING NOT NULL`.
fn foo_schema() -> Schema {
    Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "foo1", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(2, "foo2", Type::Primitive(PrimitiveType::String))
                .into(),
        ])
        .build()
        .unwrap()
}

#[tokio::test]
async fn test_provider_plan_stream_schema() -> Result<(), Box<dyn Error>> {
    let fixtures = FixtureCatalog::try_new().await?;
    fixtures
        .table(
            TableIdent::from_strs(["test_provider_get_table_schema", "my_table"])?,
            foo_schema(),
        )
        .create()
        .await?;
    let ctx = SessionContext::new();
    ctx.register_catalog(
        "catalog",
        Arc::new(IcebergCatalogProvider::try_new(fixtures.catalog()).await?),
    );

    let provider = ctx.catalog("catalog").unwrap();
    let schema = provider.schema("test_provider_get_table_schema").unwrap();

    let table = schema.table("my_table").await.unwrap().unwrap();
    let table_schema = table.schema();

    let expected = [("foo1", &DataType::Int32), ("foo2", &DataType::Utf8)];

    for (field, exp) in table_schema.fields().iter().zip(expected.iter()) {
        assert_eq!(field.name(), exp.0);
        assert_eq!(field.data_type(), exp.1);
        assert!(!field.is_nullable())
    }

    let df = ctx
        .sql("select foo2 from catalog.test_provider_get_table_schema.my_table")
        .await
        .unwrap();

    let task_ctx = Arc::new(df.task_ctx());
    let plan = df.create_physical_plan().await.unwrap();
    assert_eq!(plan.properties().partitioning.partition_count(), 1);
    let stream = plan.execute(0, task_ctx).unwrap();

    // Ensure both the plan and the stream conform to the same schema
    assert_eq!(plan.schema(), stream.schema());
    assert_eq!(
        stream.schema().as_ref(),
        &ArrowSchema::new(vec![
            Field::new("foo2", DataType::Utf8, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "2".to_string(),
            )]))
        ]),
    );

    Ok(())
}

#[tokio::test]
async fn test_provider_list_table_names() -> Result<(), Box<dyn Error>> {
    let fixtures = FixtureCatalog::try_new().await?;
    fixtures
        .table(
            TableIdent::from_strs(["test_provider_list_table_names", "my_table"])?,
            foo_schema(),
        )
        .create()
        .await?;
    let ctx = SessionContext::new();
    ctx.register_catalog(
        "catalog",
        Arc::new(IcebergCatalogProvider::try_new(fixtures.catalog()).await?),
    );

    let provider = ctx.catalog("catalog").unwrap();
    let schema = provider.schema("test_provider_list_table_names").unwrap();

    let result = schema.table_names();

    insta::assert_debug_snapshot!(&result, @r#"
        [
            "my_table",
            "my_table$snapshots",
            "my_table$manifests",
            "my_table$history",
        ]
    "#);

    Ok(())
}

#[tokio::test]
async fn test_provider_list_schema_names() -> Result<(), Box<dyn Error>> {
    let fixtures = FixtureCatalog::try_new().await?;
    fixtures
        .catalog()
        .create_namespace(
            &NamespaceIdent::new("test_provider_list_schema_names".to_string()),
            HashMap::new(),
        )
        .await?;
    let ctx = SessionContext::new();
    ctx.register_catalog(
        "catalog",
        Arc::new(IcebergCatalogProvider::try_new(fixtures.catalog()).await?),
    );

    let provider = ctx.catalog("catalog").unwrap();

    let expected = ["test_provider_list_schema_names"];
    let result = provider.schema_names();

    assert!(
        expected
            .iter()
            .all(|item| result.contains(&item.to_string()))
    );
    Ok(())
}

#[tokio::test]
async fn test_session_catalog_uses_fixed_context() -> Result<(), Box<dyn Error>> {
    let fixtures = FixtureCatalog::try_new().await?;
    fixtures
        .table(
            TableIdent::from_strs(["test_ns", "my_table"])?,
            foo_schema(),
        )
        .create()
        .await?;
    let catalog = Arc::new(RecordingSessionCatalog::new(fixtures.catalog()));
    let iceberg_context = IcebergSessionContext::builder()
        .identity("test-user".to_string())
        .properties(HashMap::from([(
            "tenant".to_string(),
            "test-tenant".to_string(),
        )]))
        .credentials(HashMap::from([(
            "token".to_string(),
            SensitiveString::from("test-token".to_string()),
        )]))
        .build();
    let provider = IcebergCatalogProvider::try_new_with_session_catalog(
        catalog.clone(),
        iceberg_context.clone(),
    )
    .await?;

    let ctx = SessionContext::new();
    ctx.register_catalog("catalog", Arc::new(provider));
    let plan = ctx
        .sql("SELECT foo2 FROM catalog.test_ns.my_table")
        .await?
        .create_physical_plan()
        .await?;
    assert_eq!(plan.schema().field(0).name(), "foo2");

    let calls = catalog.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(operation, _)| *operation)
            .collect::<Vec<_>>(),
        ["list_namespaces", "list_tables", "load_table", "load_table"],
    );
    for (_, context) in calls.iter() {
        assert_eq!(context.session_id(), iceberg_context.session_id());
        assert_eq!(context.identity(), iceberg_context.identity());
        assert_eq!(context.properties(), iceberg_context.properties());
        assert_eq!(context.credentials(), iceberg_context.credentials());
    }

    Ok(())
}

#[tokio::test]
async fn test_session_catalog_forwards_table_load_error() -> Result<(), Box<dyn Error>> {
    let fixtures = FixtureCatalog::try_new().await?;
    fixtures
        .table(
            TableIdent::from_strs(["test_ns", "my_table"])?,
            foo_schema(),
        )
        .create()
        .await?;
    let catalog = Arc::new(RecordingSessionCatalog {
        deny_table_loads: true,
        ..RecordingSessionCatalog::new(fixtures.catalog())
    });

    let error = IcebergCatalogProvider::try_new_with_session_catalog(
        catalog,
        IcebergSessionContext::empty(),
    )
    .await
    .unwrap_err();
    let error = from_datafusion_error(error);
    assert_eq!(error.kind(), ErrorKind::PreconditionFailed);
    assert_eq!(error.message(), "table load denied");

    Ok(())
}

#[tokio::test]
async fn test_query_resolution_reads_data_and_metadata_with_each_context()
-> Result<(), Box<dyn Error>> {
    let alice = fixture_with_row(17).await?;
    let bob = fixture_with_row(29).await?;
    let catalog = RecordingSessionCatalog {
        deny_listing: true,
        catalogs_by_identity: HashMap::from([
            ("alice".to_string(), alice.catalog()),
            ("bob".to_string(), bob.catalog()),
        ]),
        ..RecordingSessionCatalog::new(alice.catalog())
    };
    let alice_context = IcebergSessionContext::builder()
        .identity("alice".to_string())
        .build();
    let bob_context = IcebergSessionContext::builder()
        .identity("bob".to_string())
        .build();

    let (alice_rows, bob_rows) = tokio::try_join!(
        run_resolved_query(&catalog, alice_context.clone()),
        run_resolved_query(&catalog, bob_context.clone()),
    )?;
    for (batches, expected) in [(alice_rows, 17), (bob_rows, 29)] {
        let ids: Vec<_> = batches
            .iter()
            .flat_map(|batch| batch.column(0).as_primitive::<Int32Type>().values())
            .copied()
            .collect();
        assert_eq!(ids, [expected]);
    }

    // Each query loads the table once, even with multiple names and a metadata
    // reference. Catalog listing is denied for both identities.
    let calls = catalog.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    for expected in [alice_context, bob_context] {
        let (operation, context) = calls
            .iter()
            .find(|(_, context)| context.identity() == expected.identity())
            .unwrap();
        assert_eq!(*operation, "load_table");
        assert_eq!(context.session_id(), expected.session_id());
    }

    Ok(())
}

#[tokio::test]
async fn test_query_resolution_requires_context_before_catalog_calls()
-> Result<(), Box<dyn Error>> {
    let fixtures = FixtureCatalog::try_new().await?;
    let catalog = RecordingSessionCatalog::new(fixtures.catalog());
    let mut config =
        SessionConfig::new().with_option_extension(IcebergDataFusionConfig::default());
    assert!(
        config
            .options_mut()
            .set("iceberg.identity", "alice")
            .is_err()
    );

    let error = IcebergCatalogProvider::resolve_for_query(
        &catalog,
        "iceberg",
        &[TableReference::full("iceberg", "test_ns", "my_table")],
        &config,
    )
    .await
    .unwrap_err();
    assert!(matches!(error, DataFusionError::Configuration(_)));
    assert!(
        error
            .to_string()
            .contains("requires a SessionContext extension")
    );
    assert!(catalog.calls.lock().unwrap().is_empty());

    Ok(())
}

#[tokio::test]
async fn test_query_resolution_skips_references_to_other_catalogs()
-> Result<(), Box<dyn Error>> {
    let fixtures = FixtureCatalog::try_new().await?;
    let catalog = RecordingSessionCatalog::new(fixtures.catalog());
    let config = SessionConfig::new()
        .with_default_catalog_and_schema("local", "test_ns")
        .with_extension(Arc::new(IcebergSessionContext::empty()));

    IcebergCatalogProvider::resolve_for_query(
        &catalog,
        "iceberg",
        &[
            TableReference::bare("local_table"),
            TableReference::full("other", "test_ns", "other_table"),
        ],
        &config,
    )
    .await?;
    assert!(catalog.calls.lock().unwrap().is_empty());

    Ok(())
}

async fn fixture_with_row(id: i32) -> Result<FixtureCatalog, Box<dyn Error>> {
    let fixtures = FixtureCatalog::try_new().await?;
    let mut table = fixtures
        .table(
            TableIdent::from_strs(["test_ns", "my_table"])?,
            foo_schema(),
        )
        .create()
        .await?;
    let batch = RecordBatch::try_from_iter([
        ("foo1", Arc::new(Int32Array::from(vec![id])) as ArrayRef),
        (
            "foo2",
            Arc::new(StringArray::from(vec!["value"])) as ArrayRef,
        ),
    ])?;
    table.append().file(batch).commit().await?;
    Ok(fixtures)
}

async fn run_resolved_query(
    catalog: &dyn SessionCatalog,
    context: IcebergSessionContext,
) -> DataFusionResult<Vec<RecordBatch>> {
    let config = SessionConfig::new()
        .with_default_catalog_and_schema("iceberg", "test_ns")
        .with_option_extension(IcebergDataFusionConfig::default())
        .set_bool("iceberg.execution.eager_file_planning", true)
        .with_extension(Arc::new(context));
    let ctx = SessionContext::new_with_config(config);
    let state = ctx.state();
    let dialect = state.config().options().sql_parser.dialect;
    let statement = state.sql_to_statement(
        "SELECT data.foo1, snapshots.snapshot_id FROM my_table AS data \
         JOIN iceberg.test_ns.my_table AS qualified ON data.foo1 = qualified.foo1 \
         CROSS JOIN test_ns.\"my_table$snapshots\" AS snapshots",
        &dialect,
    )?;
    let references = state.resolve_table_references(&statement)?;
    let provider = IcebergCatalogProvider::resolve_for_query(
        catalog,
        "iceberg",
        &references,
        state.config(),
    )
    .await?;
    ctx.register_catalog("iceberg", Arc::new(provider));
    let plan = ctx.state().statement_to_plan(statement).await?;
    ctx.execute_logical_plan(plan).await?.collect().await
}

#[derive(Debug)]
struct RecordingSessionCatalog {
    inner: Arc<dyn Catalog>,
    calls: Mutex<Vec<(&'static str, IcebergSessionContext)>>,
    deny_table_loads: bool,
    deny_listing: bool,
    catalogs_by_identity: HashMap<String, Arc<dyn Catalog>>,
}

impl RecordingSessionCatalog {
    fn new(inner: Arc<dyn Catalog>) -> Self {
        Self {
            inner,
            calls: Mutex::default(),
            deny_table_loads: false,
            deny_listing: false,
            catalogs_by_identity: HashMap::new(),
        }
    }

    fn record(&self, operation: &'static str, context: &IcebergSessionContext) {
        self.calls
            .lock()
            .unwrap()
            .push((operation, context.clone()));
    }
}

#[async_trait]
impl SessionCatalog for RecordingSessionCatalog {
    async fn list_namespaces(
        &self,
        context: &IcebergSessionContext,
        parent: Option<&NamespaceIdent>,
    ) -> IcebergResult<Vec<NamespaceIdent>> {
        self.record("list_namespaces", context);
        if self.deny_listing {
            return Err(IcebergError::new(
                ErrorKind::PreconditionFailed,
                "listing denied",
            ));
        }
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        context: &IcebergSessionContext,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> IcebergResult<Namespace> {
        self.record("create_namespace", context);
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(
        &self,
        context: &IcebergSessionContext,
        namespace: &NamespaceIdent,
    ) -> IcebergResult<Namespace> {
        self.record("get_namespace", context);
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(
        &self,
        context: &IcebergSessionContext,
        namespace: &NamespaceIdent,
    ) -> IcebergResult<bool> {
        self.record("namespace_exists", context);
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        context: &IcebergSessionContext,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> IcebergResult<()> {
        self.record("update_namespace", context);
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(
        &self,
        context: &IcebergSessionContext,
        namespace: &NamespaceIdent,
    ) -> IcebergResult<()> {
        self.record("drop_namespace", context);
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(
        &self,
        context: &IcebergSessionContext,
        namespace: &NamespaceIdent,
    ) -> IcebergResult<Vec<TableIdent>> {
        self.record("list_tables", context);
        if self.deny_listing {
            return Err(IcebergError::new(
                ErrorKind::PreconditionFailed,
                "listing denied",
            ));
        }
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        context: &IcebergSessionContext,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> IcebergResult<Table> {
        self.record("create_table", context);
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(
        &self,
        context: &IcebergSessionContext,
        table: &TableIdent,
    ) -> IcebergResult<Table> {
        self.record("load_table", context);
        if self.deny_table_loads {
            return Err(IcebergError::new(
                ErrorKind::PreconditionFailed,
                "table load denied",
            ));
        }
        let catalog = context
            .identity()
            .and_then(|identity| self.catalogs_by_identity.get(identity))
            .unwrap_or(&self.inner);
        catalog.load_table(table).await
    }

    async fn drop_table(
        &self,
        context: &IcebergSessionContext,
        table: &TableIdent,
    ) -> IcebergResult<()> {
        self.record("drop_table", context);
        self.inner.drop_table(table).await
    }

    async fn purge_table(
        &self,
        context: &IcebergSessionContext,
        table: &TableIdent,
    ) -> IcebergResult<()> {
        self.record("purge_table", context);
        self.inner.purge_table(table).await
    }

    async fn table_exists(
        &self,
        context: &IcebergSessionContext,
        table: &TableIdent,
    ) -> IcebergResult<bool> {
        self.record("table_exists", context);
        self.inner.table_exists(table).await
    }

    async fn rename_table(
        &self,
        context: &IcebergSessionContext,
        src: &TableIdent,
        dest: &TableIdent,
    ) -> IcebergResult<()> {
        self.record("rename_table", context);
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        context: &IcebergSessionContext,
        table: &TableIdent,
        metadata_location: String,
    ) -> IcebergResult<Table> {
        self.record("register_table", context);
        self.inner.register_table(table, metadata_location).await
    }

    async fn update_table(
        &self,
        context: &IcebergSessionContext,
        commit: TableCommit,
    ) -> IcebergResult<Table> {
        self.record("update_table", context);
        self.inner.update_table(commit).await
    }
}
