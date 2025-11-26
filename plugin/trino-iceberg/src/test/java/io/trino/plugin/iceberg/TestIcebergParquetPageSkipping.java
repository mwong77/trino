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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.execution.QueryStats;
import io.trino.operator.OperatorStats;
import io.trino.spi.QueryId;
import io.trino.spi.metrics.Count;
import io.trino.spi.metrics.Metric;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.parquet.reader.ParquetReader.COLUMN_INDEX_ROWS_FILTERED;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.String.format;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static org.assertj.core.api.Assertions.assertThat;

// Since trino does not write parquet column indexes when creating column indexes, we need
// to replace the existing parquet file in an iceberg table with a parquet file that does
// have parquet column indexes for each of the iceberg tables in each of the tests in this class.
public class TestIcebergParquetPageSkipping
        extends AbstractTestQueryFramework
{
    private File metastoreDir;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        File tempDir = Files.createTempDirectory("test_iceberg_parquet_page_skipping").toFile();
        this.metastoreDir = new File(tempDir, "iceberg_data");

        DistributedQueryRunner queryRunner = IcebergQueryRunner.builder()
                .setMetastoreDirectory(metastoreDir)
                .setIcebergProperties(Map.of(
                        // we need this since we replace the parquet file directly
                        "iceberg.use-file-size-from-metadata", "false"))
                .build();

        return queryRunner;
    }

    // Provides boolean values for parameterized tests
    private static List<Boolean> optimizedReaderSettings()
    {
        return ImmutableList.of(true, false);
    }

    @ParameterizedTest
    @MethodSource("optimizedReaderSettings")
    public void testRowGroupPruningFromPageIndexes(boolean optimizedReaderEnabled)
            throws Exception
    {
        String tableName = "test_row_group_pruning_" + randomNameSuffix();
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        InputStream inputStream = classLoader.getResourceAsStream("parquet_page_skipping/orders_sorted_by_totalprice/" +
                "000000_0_ca5374d9-007e-4bbd-8717-bac6677b6ee7_20230725_074756_00016_6ramm");
        assertUpdate(
                """
                        CREATE TABLE %s (
                           orderkey bigint,
                           custkey bigint,
                           orderstatus varchar(1),
                           totalprice double,
                           orderdate date,
                           orderpriority varchar(15),
                           clerk varchar(15),
                           shippriority integer,
                           comment varchar(79),
                           rvalues double array)
                        WITH (
                           format = 'PARQUET')
                        """.formatted(tableName));

        assertUpdate(format("INSERT INTO %s SELECT *, ARRAY[rand(), rand(), rand()] FROM tpch.tiny.orders", tableName), 15000);

        Path parquetFilePath = Path.of((String) computeScalar(format("SELECT DISTINCT file_path FROM \"%s$files\"", tableName)));

        Files.copy(inputStream, parquetFilePath, REPLACE_EXISTING);
        Files.delete(parquetFilePath.resolveSibling(format(".%s.crc", parquetFilePath.getFileName())));

        int rowCount = assertColumnIndexResults(
                optimizedReaderEnabled,
                "SELECT * FROM " + tableName + " WHERE totalprice BETWEEN 100000 AND 131280 AND clerk = 'Clerk#000000624'");
        assertThat(rowCount).isGreaterThan(0);

        // `totalprice BETWEEN 51890 AND 51900` is chosen to lie between min/max values of row group
        // but outside page level min/max boundaries to trigger pruning of row group using column index
        assertRowGroupPruning(
                optimizedReaderEnabled,
                "SELECT * FROM " + tableName + " WHERE totalprice BETWEEN 51890 AND 51900 AND orderkey > 0");
        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @MethodSource("optimizedReaderSettings")
    public void testFilteringWithColumnIndex(boolean optimizedReaderEnabled)
            throws IOException
    {
        String tableName = "test_page_filtering_" + randomNameSuffix();
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        InputStream inputStream = classLoader.getResourceAsStream("parquet_page_skipping/lineitem_sorted_by_suppkey/" +
                "000000_0_a94130b9-2234-4000-9162-4114aefcd919_20230725_103128_00063_6ramm");

        assertUpdate(format(
                "CREATE TABLE %s (suppkey bigint, extendedprice decimal(12, 2), shipmode varchar(10), comment varchar(44)) " +
                        "WITH (format = 'PARQUET')",
                tableName));

        assertUpdate(format("INSERT INTO %s SELECT suppkey, extendedprice, shipmode, comment FROM tpch.tiny.lineitem", tableName), 60175);

        Path parquetFilePath = Path.of((String) computeScalar(format("SELECT DISTINCT file_path FROM \"%s$files\"", tableName)));

        Files.copy(inputStream, parquetFilePath, REPLACE_EXISTING);
        Files.delete(parquetFilePath.resolveSibling(format(".%s.crc", parquetFilePath.getFileName())));

        verifyFilteringWithColumnIndex(optimizedReaderEnabled, "SELECT * FROM " + tableName + " WHERE suppkey = 10");
        verifyFilteringWithColumnIndex(optimizedReaderEnabled, "SELECT * FROM " + tableName + " WHERE suppkey BETWEEN 25 AND 35");
        verifyFilteringWithColumnIndex(optimizedReaderEnabled, "SELECT * FROM " + tableName + " WHERE suppkey >= 60");
        verifyFilteringWithColumnIndex(optimizedReaderEnabled, "SELECT * FROM " + tableName + " WHERE suppkey <= 40");
        verifyFilteringWithColumnIndex(optimizedReaderEnabled, "SELECT * FROM " + tableName + " WHERE suppkey IN (25, 35, 50, 80)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @MethodSource("optimizedReaderSettings")
    public void testFilteringWithColumnIndexAndPartitionFilter(boolean optimizedReaderEnabled)
            throws IOException
    {
        String partitionedTable = createOrdersSortedByCustKeyTable("shippriority");
        String unpartitionedTable = createOrdersSortedByCustKeyTable();

        // The following query will trigger the partition filter to be pushed down.
        // This test addresses issue described here:
        // https://github.com/trinodb/trino/pull/13584#issuecomment-2121109999
        String queryTemplate = """
            SELECT count(distinct custkey)
            FROM %s
            WHERE shippriority in (
                SELECT distinct shippriority
                FROM %s
                WHERE custkey = 10
            )
        """;

        verifyFilteringWithColumnIndex(
                optimizedReaderEnabled,
                queryTemplate.formatted(partitionedTable, unpartitionedTable));

        assertUpdate("DROP TABLE " + partitionedTable);
        assertUpdate("DROP TABLE " + unpartitionedTable);
    }

    @ParameterizedTest
    @MethodSource("optimizedReaderSettings")
    public void testFilteringWithColumnIndexAndRenamedColumns(boolean optimizedReaderEnabled)
            throws IOException
    {
        String table = createOrdersSortedByCustKeyTable();

        // Rename columns in table
        assertUpdate("ALTER TABLE " + table + " RENAME COLUMN custkey TO customer_key");
        assertUpdate("ALTER TABLE " + table + " RENAME COLUMN orderkey TO order_key");

        verifyFilteringWithColumnIndex(optimizedReaderEnabled,
                "SELECT customer_key, order_key FROM " + table + " WHERE customer_key = 10 or customer_key = 787");
        verifyFilteringWithColumnIndex(optimizedReaderEnabled,
                "SELECT customer_key, order_key FROM " + table + " WHERE customer_key BETWEEN 25 AND 35");
        verifyFilteringWithColumnIndex(optimizedReaderEnabled,
                "SELECT customer_key, order_key FROM " + table + " WHERE customer_key IN (10, 1350, 1400)");

        assertUpdate("DROP TABLE " + table);
    }

    @ParameterizedTest
    @MethodSource("optimizedReaderSettings")
    public void testFilteringWithColumnIndexAndMerge(boolean optimizedReaderEnabled)
            throws IOException
    {
        String sourceTable = createOrdersSortedByCustKeyTable();
        String targetTableWithIndex = createOrdersSortedByCustKeyTable();
        String targetTableWithoutIndex = createOrdersSortedByCustKeyTable();

        // Modify both targets identically
        modifyTargetTableForMergeTest(optimizedReaderEnabled, targetTableWithIndex);
        modifyTargetTableForMergeTest(optimizedReaderEnabled, targetTableWithoutIndex);

        // Add new rows to source table
        addNewRowsToSourceForMergeTest(optimizedReaderEnabled, sourceTable);

        final String mergeQuery = """
                MERGE INTO %s t USING %s s
                    ON (t.orderkey = s.orderkey AND t.custkey IN (5, 1009))
                    WHEN MATCHED AND s.orderstatus = 'F'
                        THEN DELETE
                    WHEN MATCHED
                        THEN UPDATE SET shippriority = s.shippriority, orderpriority = s.orderpriority
                    WHEN NOT MATCHED AND s.custkey IN (5, 1009)
                        THEN INSERT (orderkey, custkey, orderstatus, totalprice, orderdate, orderpriority, clerk, shippriority, comment, rvalues)
                             VALUES (s.orderkey, s.custkey, s.orderstatus, s.totalprice, s.orderdate, s.orderpriority, s.clerk, s.shippriority, s.comment, s.rvalues)
                """;

        // Test that merge with column index enabled scans lesser bytes than merge without column index enabled
        // and the merge query results are the same.
        verifyFilteringWithColumnIndex(
                optimizedReaderEnabled,
                mergeQuery.formatted(targetTableWithIndex, sourceTable),
                mergeQuery.formatted(targetTableWithoutIndex, sourceTable));

        // Verify that all rows where custkey in (5, 1009) are the same across the modified rows.
        // Treat query on target table without index enabled as source of truth for results and compare
        // against query on target with index enabled.
        final String verifyQuery = """
                SELECT orderkey, custkey, orderstatus, orderpriority, shippriority
                FROM %s
                WHERE custkey in (5, 1009)
                ORDER BY orderkey
                """;

        assertColumnIndexResults(
                optimizedReaderEnabled,
                verifyQuery.formatted(targetTableWithIndex),
                verifyQuery.formatted(targetTableWithoutIndex));

        assertUpdate("DROP TABLE IF EXISTS " + sourceTable);
        assertUpdate("DROP TABLE IF EXISTS " + targetTableWithIndex);
        assertUpdate("DROP TABLE IF EXISTS " + targetTableWithoutIndex);
    }

    @ParameterizedTest
    @MethodSource("optimizedReaderSettings")
    public void testFilteringWithColumnIndexAndUpdates(boolean optimizedReaderEnabled)
            throws IOException
    {
        String tableWithIndex = createOrdersSortedByCustKeyTable();
        String tableWithoutIndex = createOrdersSortedByCustKeyTable();

        testUpdateAndVerify(optimizedReaderEnabled, tableWithIndex, tableWithoutIndex,
                "orderstatus = 'Z', orderkey = 0", "custkey = 10", "orderkey, orderstatus", 1);
        testUpdateAndVerify(optimizedReaderEnabled, tableWithIndex, tableWithoutIndex,
                "orderstatus = 'Z', orderkey = 0", "custkey BETWEEN 435 AND 437", "orderkey, orderstatus", 1);
        testUpdateAndVerify(optimizedReaderEnabled, tableWithIndex, tableWithoutIndex,
                "orderstatus = 'Z', orderkey = 0", "custkey > 1447", "orderkey, orderstatus", 1);
        testUpdateAndVerify(optimizedReaderEnabled, tableWithIndex, tableWithoutIndex,
                "orderstatus = 'Z', orderkey = 0", "custkey <= 20", "orderkey, orderstatus", 1);
        testUpdateAndVerify(optimizedReaderEnabled, tableWithIndex, tableWithoutIndex,
                "orderstatus = 'Z', orderkey = 0", "custkey IN (25, 35, 50, 1350, 1447)", "orderkey, orderstatus", 1);

        assertUpdate("DROP TABLE " + tableWithIndex);
        assertUpdate("DROP TABLE " + tableWithoutIndex);
    }

    @ParameterizedTest
    @MethodSource("optimizedReaderSettings")
    public void testFilteringWithColumnIndexAndPositionalDeletes(boolean optimizedReaderEnabled)
            throws IOException
    {
        String tableWithIndex = createOrdersSortedByCustKeyTable();
        String tableWithoutIndex = createOrdersSortedByCustKeyTable();

        // Test deletes from different pages across different row groups in file
        testDeleteAndVerify(optimizedReaderEnabled, tableWithIndex, tableWithoutIndex, "custkey = 10");
        testDeleteAndVerify(optimizedReaderEnabled, tableWithIndex, tableWithoutIndex, "custkey BETWEEN 435 AND 437");
        testDeleteAndVerify(optimizedReaderEnabled, tableWithIndex, tableWithoutIndex, "custkey > 1447");
        testDeleteAndVerify(optimizedReaderEnabled, tableWithIndex, tableWithoutIndex, "custkey <= 20");
        testDeleteAndVerify(optimizedReaderEnabled, tableWithIndex, tableWithoutIndex, "custkey IN (25, 35, 50, 1350, 1447)");

        assertUpdate("DROP TABLE " + tableWithIndex);
        assertUpdate("DROP TABLE " + tableWithoutIndex);
    }

    private void modifyTargetTableForMergeTest(boolean optimizedReaderEnabled, String tableName)
    {
        // Delete rows from both custkeys
        // - custkey: 5 -> orderkey: 8260, 54886
        // - custkey: 1009 -> orderkey: 2083, 31168
        assertUpdate(getSessionWithoutParquetColumnIndexing(optimizedReaderEnabled),
                "DELETE FROM " + tableName + " WHERE custkey in (5, 1009) AND orderkey IN (8260, 54886, 2083, 31168)", 4);

        // Update shippriority for both custkeys
        // - custkey: 5 -> orderkey: 44129, 14308, 11746
        // - custkey: 1009 -> orderkey: 13639, 15232, 18343
        assertUpdate(getSessionWithoutParquetColumnIndexing(optimizedReaderEnabled),
                "UPDATE " + tableName +
                " SET shippriority = 100 WHERE custkey in (5, 1009) AND orderkey IN (44129, 14308, 11746, 13639, 15232, 18343)", 6);

        // Update orderpriority for both custkeys
        // - custkey: 5 -> orderkey: 44129, 14308
        // - custkey: 1009 -> orderkey: 13639, 15232
        assertUpdate(getSessionWithoutParquetColumnIndexing(optimizedReaderEnabled),
                "UPDATE " + tableName +
                " SET orderpriority = '5-LOW' WHERE custkey in (5, 1009) AND orderkey IN (44129, 14308, 13639, 15232)", 4);
    }

    private void addNewRowsToSourceForMergeTest(boolean optimizedReaderEnabled, String tableName)
    {
        // Add new rows for both custkeys
        assertUpdate(getSessionWithoutParquetColumnIndexing(optimizedReaderEnabled), """
                INSERT INTO %s VALUES
                    (60001, 5, 'O', 50000.00, DATE '2024-01-15', '1-URGENT', 'Clerk#000000100', 0, 'new5-1', ARRAY[0.1, 0.2, 0.3]),
                    (60002, 5, 'P', 75000.00, DATE '2024-01-20', '2-HIGH', 'Clerk#000000200', 0, 'new5-2', ARRAY[0.4, 0.5, 0.6]),
                    (60003, 1009, 'O', 60000.00, DATE '2024-01-25', '1-URGENT', 'Clerk#000000300', 0, 'new1009-1', ARRAY[0.7, 0.8, 0.9]),
                    (60004, 1009, 'P', 85000.00, DATE '2024-01-30', '3-MEDIUM', 'Clerk#000000400', 0, 'new1009-2', ARRAY[0.2, 0.3, 0.4])
                """.formatted(tableName), 4);
    }

    private void testUpdateAndVerify(
            boolean optimizedReaderEnabled,
            String tableWithIndex,
            String tableWithoutIndex,
            String setClause,
            String whereClause,
            String verifyColumn,
            int expectedDistinctCount)
    {
        String updateQuery = "UPDATE %s SET %s WHERE %s";

        assertThat(verifyFilteringWithColumnIndex(optimizedReaderEnabled,
                "SELECT distinct %s FROM %s WHERE %s".formatted(verifyColumn, tableWithIndex, whereClause)))
                .isGreaterThan(expectedDistinctCount);
        assertThat(verifyFilteringWithColumnIndex(optimizedReaderEnabled,
                "SELECT distinct %s FROM %s WHERE %s".formatted(verifyColumn, tableWithoutIndex, whereClause)))
                .isGreaterThan(expectedDistinctCount);

        verifyFilteringWithColumnIndex(
                optimizedReaderEnabled,
                updateQuery.formatted(tableWithIndex, setClause, whereClause),
                updateQuery.formatted(tableWithoutIndex, setClause, whereClause));

        assertThat(verifyFilteringWithColumnIndex(optimizedReaderEnabled,
                "SELECT distinct %s FROM %s WHERE %s".formatted(verifyColumn, tableWithIndex, whereClause)))
                .isEqualTo(expectedDistinctCount);
        assertThat(verifyFilteringWithColumnIndex(optimizedReaderEnabled,
                "SELECT distinct %s FROM %s WHERE %s".formatted(verifyColumn, tableWithoutIndex, whereClause)))
                .isEqualTo(expectedDistinctCount);
    }

    private void testDeleteAndVerify(
            boolean optimizedReaderEnabled,
            String tableWithIndex,
            String tableWithoutIndex,
            String whereClause)
    {
        assertThat(verifyFilteringWithColumnIndex(optimizedReaderEnabled,
                "SELECT custkey, orderkey, orderstatus, clerk FROM " + tableWithIndex + " WHERE " + whereClause))
                .isGreaterThan(0);
        assertThat(verifyFilteringWithColumnIndex(optimizedReaderEnabled,
                "SELECT custkey, orderkey, orderstatus, clerk FROM " + tableWithoutIndex + " WHERE " + whereClause))
                .isGreaterThan(0);

        verifyFilteringWithColumnIndex(
                optimizedReaderEnabled,
                "DELETE FROM " + tableWithIndex + " WHERE " + whereClause,
                "DELETE FROM " + tableWithoutIndex + " WHERE " + whereClause);

        assertThat(verifyFilteringWithColumnIndex(optimizedReaderEnabled,
                "SELECT custkey, orderkey, orderstatus, clerk FROM " + tableWithIndex + " WHERE " + whereClause))
                .isEqualTo(0);
        assertThat(verifyFilteringWithColumnIndex(optimizedReaderEnabled,
                "SELECT custkey, orderkey, orderstatus, clerk FROM " + tableWithoutIndex + " WHERE " + whereClause))
                .isEqualTo(0);
    }

    private String createOrdersSortedByCustKeyTable()
            throws IOException
    {
        return createOrdersSortedByCustKeyTable(null);
    }

    /**
     * This method creates a table that references a file with multiple row groups and pages
     */
    private String createOrdersSortedByCustKeyTable(String partitionedBy)
            throws IOException
    {
        String tableName = "test_page_filtering_orders_sorted_by_custkey_" + randomNameSuffix();
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        InputStream inputStream = classLoader.getResourceAsStream("parquet_page_skipping/orders_sorted_by_custkey/" +
                "00000-4-cbafc0f1-5f38-41da-9670-6a069763bdd6-00001.parquet");

        String withClause = partitionedBy != null
                ? format("partitioning = ARRAY['%s'], format = 'PARQUET'", partitionedBy)
                : "format = 'PARQUET'";

        assertUpdate(
                """
                CREATE TABLE %s (
                   orderkey bigint,
                   custkey bigint,
                   orderstatus varchar(1),
                   totalprice double,
                   orderdate date,
                   orderpriority varchar(15),
                   clerk varchar(15),
                   shippriority integer,
                   comment varchar(79),
                   rvalues double array)
                WITH (%s)
                """.formatted(tableName, withClause));

        assertUpdate(format("INSERT INTO %s SELECT *, ARRAY[rand(), rand(), rand()] FROM tpch.tiny.orders", tableName), 15000);

        Path parquetFilePath = Path.of((String) computeScalar(format("SELECT DISTINCT file_path FROM \"%s$files\"", tableName)));

        Files.copy(inputStream, parquetFilePath, REPLACE_EXISTING);
        Files.delete(parquetFilePath.resolveSibling(format(".%s.crc", parquetFilePath.getFileName())));
        return tableName;
    }

    private int assertColumnIndexResults(boolean optimizedReaderEnabled, String query)
    {
        return assertColumnIndexResults(optimizedReaderEnabled, query, query);
    }

    private int assertColumnIndexResults(
            boolean optimizedReaderEnabled,
            String queryWithColumnIndexing,
            String queryWithoutColumnIndexing)
    {
        MaterializedResult withColumnIndexing = computeActual(
                getSessionWithParquetColumnIndexing(optimizedReaderEnabled),
                queryWithColumnIndexing);
        MaterializedResult withoutColumnIndexing = computeActual(
                getSessionWithoutParquetColumnIndexing(optimizedReaderEnabled),
                queryWithoutColumnIndexing);
        assertEqualsIgnoreOrder(withColumnIndexing, withoutColumnIndexing);
        return withoutColumnIndexing.getRowCount();
    }

    private void assertRowGroupPruning(boolean optimizedReaderEnabled, @Language("SQL") String sql)
    {
        assertQueryStats(
                getSessionWithoutParquetColumnIndexing(optimizedReaderEnabled),
                sql,
                queryStats -> {
                    assertThat(queryStats.getPhysicalInputPositions()).isGreaterThan(0);
                    assertThat(queryStats.getProcessedInputPositions()).isEqualTo(queryStats.getPhysicalInputPositions());
                },
                results -> assertThat(results.getRowCount()).isEqualTo(0));

        assertQueryStats(
                getSessionWithParquetColumnIndexing(optimizedReaderEnabled),
                sql,
                queryStats -> {
                    assertThat(queryStats.getPhysicalInputPositions()).isEqualTo(0);
                    assertThat(queryStats.getProcessedInputPositions()).isEqualTo(0);
                },
                results -> assertThat(results.getRowCount()).isEqualTo(0));
    }

    private int verifyFilteringWithColumnIndex(boolean optimizedReaderEnabled, @Language("SQL") String query)
    {
        return verifyFilteringWithColumnIndex(optimizedReaderEnabled, query, query);
    }

    private int verifyFilteringWithColumnIndex(
            boolean optimizedReaderEnabled,
            @Language("SQL") String queryWithParquetColumnIndexing,
            @Language("SQL") String queryWithoutParquetColumnIndexing)
    {
        QueryRunner queryRunner = getDistributedQueryRunner();
        MaterializedResultWithPlan resultWithoutColumnIndex = queryRunner.executeWithPlan(
                getSessionWithoutParquetColumnIndexing(optimizedReaderEnabled),
                queryWithoutParquetColumnIndexing);
        QueryStats queryStatsWithoutColumnIndex = getQueryStats(resultWithoutColumnIndex.queryId());
        assertThat(queryStatsWithoutColumnIndex.getPhysicalInputPositions()).isGreaterThan(0);
        Map<String, Metric<?>> metricsWithoutColumnIndex = getScanOperatorStats(resultWithoutColumnIndex.queryId())
                .getConnectorMetrics()
                .getMetrics();
        assertThat(metricsWithoutColumnIndex).doesNotContainKey(COLUMN_INDEX_ROWS_FILTERED);

        MaterializedResultWithPlan resultWithColumnIndex = queryRunner.executeWithPlan(getSession(), queryWithParquetColumnIndexing);
        QueryStats queryStatsWithColumnIndex = getQueryStats(resultWithColumnIndex.queryId());
        assertThat(queryStatsWithColumnIndex.getPhysicalInputPositions()).isGreaterThan(0);
        assertThat(queryStatsWithColumnIndex.getPhysicalInputPositions())
                .isLessThan(queryStatsWithoutColumnIndex.getPhysicalInputPositions());
        Map<String, Metric<?>> metricsWithColumnIndex = getScanOperatorStats(resultWithColumnIndex.queryId())
                .getConnectorMetrics()
                .getMetrics();
        assertThat(metricsWithColumnIndex).containsKey(COLUMN_INDEX_ROWS_FILTERED);
        assertThat(((Count<?>) metricsWithColumnIndex.get(COLUMN_INDEX_ROWS_FILTERED)).getTotal())
                .isGreaterThan(0);

        assertEqualsIgnoreOrder(resultWithColumnIndex.result(), resultWithoutColumnIndex.result());
        return resultWithColumnIndex.result().getRowCount();
    }

    private QueryStats getQueryStats(QueryId queryId)
    {
        return getDistributedQueryRunner().getCoordinator()
                .getQueryManager()
                .getFullQueryInfo(queryId)
                .getQueryStats();
    }

    private OperatorStats getScanOperatorStats(QueryId queryId)
    {
        return getQueryStats(queryId)
                .getOperatorSummaries()
                .stream()
                .filter(summary -> summary.getOperatorType().startsWith("Scan"))
                .collect(onlyElement());
    }

    private Session getSessionWithParquetColumnIndexing(boolean optimizedReaderEnabled)
    {
        Session currentSession = getSession();
        return Session.builder(currentSession)
                .setCatalogSessionProperty(currentSession.getCatalog().orElseThrow(), "parquet_use_column_index", "true")
                .setCatalogSessionProperty(currentSession.getCatalog().orElseThrow(), "parquet_optimized_reader_enabled", String.valueOf(optimizedReaderEnabled))
                .build();
    }

    private Session getSessionWithoutParquetColumnIndexing(boolean optimizedReaderEnabled)
    {
        Session currentSession = getSession();
        return Session.builder(currentSession)
                .setCatalogSessionProperty(currentSession.getCatalog().orElseThrow(), "parquet_use_column_index", "false")
                .setCatalogSessionProperty(currentSession.getCatalog().orElseThrow(), "parquet_optimized_reader_enabled", String.valueOf(optimizedReaderEnabled))
                .build();
    }
}
