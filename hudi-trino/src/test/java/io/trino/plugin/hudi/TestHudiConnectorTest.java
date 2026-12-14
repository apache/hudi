/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.hudi;

import io.trino.Session;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.plugin.hudi.testing.TpchHudiTablesInitializer;
import io.trino.spi.security.Identity;
import io.trino.testing.BaseConnectorTest;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.TestingConnectorBehavior;
import io.trino.testing.sql.TestView;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.plugin.hudi.HudiQueryRunner.HUDI_CATALOG_NAME;
import static io.trino.plugin.hudi.testing.HudiTestUtils.COLUMNS_TO_HIDE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.CREATE_VIEW_WITH_SELECT_COLUMNS;
import static io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.SELECT_COLUMN;
import static io.trino.testing.TestingAccessControlManager.privilege;
import static io.trino.testing.TestingConnectorBehavior.SUPPORTS_CREATE_TABLE;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.util.Map.entry;
import static org.assertj.core.api.Assertions.assertThat;

public class TestHudiConnectorTest
        extends BaseConnectorTest
{
    private HiveMetastore metastore;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        DistributedQueryRunner queryRunner = HudiQueryRunner.builder()
                .addConnectorProperty("hudi.columns-to-hide", COLUMNS_TO_HIDE)
                .setDataLoader(new TpchHudiTablesInitializer(REQUIRED_TPCH_TABLES))
                .build();
        metastore = ((HudiConnector) queryRunner.getCoordinator().getConnector(HUDI_CATALOG_NAME))
                .getInjector().getInstance(HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        return queryRunner;
    }

    @Override
    protected boolean hasBehavior(TestingConnectorBehavior connectorBehavior)
    {
        return switch (connectorBehavior) {
            case SUPPORTS_COMMENT_ON_VIEW, SUPPORTS_COMMENT_ON_VIEW_COLUMN -> true;
            case SUPPORTS_ADD_COLUMN,
                 SUPPORTS_COMMENT_ON_COLUMN,
                 SUPPORTS_COMMENT_ON_TABLE,
                 SUPPORTS_CREATE_MATERIALIZED_VIEW,
                 SUPPORTS_CREATE_SCHEMA,
                 SUPPORTS_CREATE_TABLE,
                 SUPPORTS_DELETE,
                 SUPPORTS_DEREFERENCE_PUSHDOWN,
                 SUPPORTS_INSERT,
                 // HudiMetadata.applyLimit returns limitGuaranteed=false (multi-split connector
                 // cannot bound total rows across workers). BaseConnectorTest.testLimitPushdown
                 // requires Output->TableScan with no Limit node, which needs guaranteed=true.
                 // Stays off, matching Iceberg / Delta Lake / Hive.
                 SUPPORTS_LIMIT_PUSHDOWN,
                 SUPPORTS_MERGE,
                 SUPPORTS_REFRESH_VIEW,
                 SUPPORTS_RENAME_COLUMN,
                 SUPPORTS_RENAME_TABLE,
                 SUPPORTS_SET_COLUMN_TYPE,
                 SUPPORTS_TOPN_PUSHDOWN,
                 SUPPORTS_UPDATE -> false;
            default -> super.hasBehavior(connectorBehavior);
        };
    }

    /**
     * The data columns are typed from the Hudi table schema, which holds the TPC-H varchar columns as Avro strings: they
     * read as unbounded varchar, whatever bound the metastore declares.
     */
    @Override
    protected MaterializedResult getDescribeOrdersResult()
    {
        return resultBuilder(VARCHAR, VARCHAR, VARCHAR, VARCHAR)
                .row("orderkey", "bigint", "", "")
                .row("custkey", "bigint", "", "")
                .row("orderstatus", "varchar", "", "")
                .row("totalprice", "double", "", "")
                .row("orderdate", "date", "", "")
                .row("orderpriority", "varchar", "", "")
                .row("clerk", "varchar", "", "")
                .row("shippriority", "integer", "", "")
                .row("comment", "varchar", "", "")
                .build();
    }

    @Test
    @Override
    public void testShowCreateTable()
    {
        String schema = getSession().getSchema().orElseThrow();
        assertThat((String) computeScalar("SHOW CREATE TABLE orders"))
                .matches("\\QCREATE TABLE hudi." + schema + ".orders (\n" +
                        "   orderkey bigint,\n" +
                        "   custkey bigint,\n" +
                        "   orderstatus varchar,\n" +
                        "   totalprice double,\n" +
                        "   orderdate date,\n" +
                        "   orderpriority varchar,\n" +
                        "   clerk varchar,\n" +
                        "   shippriority integer,\n" +
                        "   comment varchar\n" +
                        ")\n" +
                        "WITH (\n" +
                        "   location = \\E'.*/orders'\n\\Q" +
                        ")");
    }

    @Test
    public void testHideHiveSysSchema()
    {
        assertThat(computeActual("SHOW SCHEMAS").getOnlyColumnAsSet()).doesNotContain("sys");
        assertQueryFails("SHOW TABLES IN hudi.sys", ".*Schema 'sys' does not exist");
    }

    @Test
    @Override
    public void testCompatibleTypeChangeForView()
    {
        // The base test requires CREATE TABLE support.
        skipTestUnless(hasBehavior(SUPPORTS_CREATE_TABLE));
        super.testCompatibleTypeChangeForView();
    }

    @Test
    @Override
    public void testCompatibleTypeChangeForView2()
    {
        // The base test requires CREATE TABLE support.
        skipTestUnless(hasBehavior(SUPPORTS_CREATE_TABLE));
        super.testCompatibleTypeChangeForView2();
    }

    @Test
    public void testViewSecurity()
    {
        Session reader = Session.builder(getSession())
                .setIdentity(Identity.ofUser("view_reader"))
                .build();
        String viewName = "test_view_security_" + randomNameSuffix();
        try {
            assertUpdate("CREATE VIEW " + viewName + " SECURITY DEFINER AS SELECT nationkey FROM nation");
            assertAccessAllowed(reader, "SELECT * FROM " + viewName, privilege(reader.getUser(), "nation", SELECT_COLUMN));
            assertAccessDenied(
                    reader,
                    "SELECT * FROM " + viewName,
                    "View owner does not have sufficient privileges: .*",
                    privilege(getSession().getUser(), "nation", CREATE_VIEW_WITH_SELECT_COLUMNS));

            assertUpdate("CREATE OR REPLACE VIEW " + viewName + " SECURITY INVOKER AS SELECT nationkey FROM nation");
            assertAccessAllowed(reader, "SELECT * FROM " + viewName, privilege(getSession().getUser(), "nation", SELECT_COLUMN));
            assertAccessDenied(
                    reader,
                    "SELECT * FROM " + viewName,
                    "Cannot select from columns .* in table .*nation.*",
                    privilege(reader.getUser(), "nation", SELECT_COLUMN));
        }
        finally {
            assertUpdate("DROP VIEW IF EXISTS " + viewName);
        }
    }

    @Test
    public void testMetastoreAfterCreateView()
    {
        try (TestView view = new TestView(getQueryRunner()::execute, "test_cache_metastore", "SELECT 1 col")) {
            assertThat(metastore.getTable("tests", view.getName()).orElseThrow().getParameters())
                    .doesNotContainKeys("trino_last_transaction_version", "trino_metadata_schema_string")
                    .contains(entry("comment", "Presto View"));
        }
    }
}
