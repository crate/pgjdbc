# Changelog

Changes in comparison to the upstream driver, forked at version REL42.2.5 and replayed
onto REL42.7.15.

## [Unreleased]
- Keep the unqualified operators and functions in the catalog queries of `PgDatabaseMetaData`,
  `PgResultSetMetaData` and `TypeInfoCache`, because CrateDB does not run the forms that
  REL42.7.15 writes there, such as `OPERATOR(pg_catalog.op)` and `pg_type_is_visible()`. This
  leaves out the fix for CVE-2026-134844, whose attack needs operators or types created by a
  user, which CrateDB does not have. The upstream tests for these forms are listed in
  `.github/stock-baseline/expected-failures.txt`
- Answer `DatabaseMetaData` with pgJDBC's pg_catalog queries, which need CrateDB 6.0 or later.
  The fork's information_schema queries listed in the older entries below are not carried over
- Run the stock tests only in the Stock baseline workflow, which fails when the tests that fail
  against PostgreSQL differ from `.github/stock-baseline/expected-failures.txt`
- Return `READ_UNCOMMITTED` from `getDefaultTransactionIsolation`, the level CrateDB reports,
  instead of pgJDBC's `READ_COMMITTED`
- Answer metadata on top of the stock `pg_catalog` queries where CrateDB differs. `getIndexInfo`
  and `getDefaultTransactionIsolation` keep the fork's implementations, CrateDB serving neither
  `pg_get_indexdef` nor a `default_transaction_isolation` setting
- Return no metadata rows for a catalog other than `crate`, and `crate` from `getCatalog()`, as
  pgJDBC does. Breaking: the fork on REL42.2.5 (crate-jdbc 2.7.0) ignored the catalog argument
  and returned the URL's database, such as `doc`, from `getCatalog()`, so a call that passes
  `""` or `doc` as the catalog returns no rows
- Leave the subcolumns of an object column out of `getColumns` and out of its `ORDINAL_POSITION`
  count. Breaking: the fork on REL42.2.5 reported CrateDB's `ordinal_position`, which counts the
  subcolumns, so a column after an object column gets a lower position
- List the JDBC escape functions as pgJDBC does, and translate `power` and `left` to `power()`
  and `left()`, CrateDB having no `pow()` and not parsing `substring(s for n)`. The fork on
  REL42.2.5 listed CrateDB function names such as `ceil` and `ln`, which the escape syntax does not use
- List in `getTypeInfo` only the type names CrateDB accepts in `CREATE TABLE`, `object` and
  `geo_point` included, without the serial types
- Return no rows from `getVersionColumns`, CrateDB having no `ctid` column
- Report `pg_catalog` tables as `SYSTEM TABLE` in `getTables`, CrateDB anchoring `~` to the
  whole name
- Return generated keys through `INSERT ... RETURNING`, which CrateDB supports since 4.2.0,
  instead of refusing `getGeneratedKeys()` and the generated-keys overloads
- Use the `doc` schema when neither the URL nor the properties name a database
- Keep upstream's `getMoreResults()`, which already returns `false` after the last result
- Declare `jackson-databind` 2.18.12 in `pgjdbc/build.gradle.kts`, for the shaded jar and in
  the source distribution's pom, upstream having replaced the Maven build the dependency came with
- Decode `char` arrays as `Byte[]` and encode `Timestamp` array elements as epoch millis in
  `ArrayDecoding` and `ArrayEncoding`, where upstream moved array handling out of `PgArray`
  and `PgConnection`
- Send `COMMIT` from `commit()` and `rollback()`, so a connection that saw `BEGIN` leaves the
  transaction block and a pool can reset it
- Read `ARRAY(OBJECT)` elements as `Map` and `ARRAY(ARRAY(...))` columns as `List`. Breaking:
  the fork on REL42.2.5 (crate-jdbc 2.7.0) returned an `ARRAY(OBJECT)` element as a `PGobject`
  holding the JSON text, so code that casts the element or parses its text has to take the `Map`
- Accept `float_vector`, `geo_point`, `geo_shape` and `character` in `createArrayOf()`
- Set SQLState `0A000` when the driver refuses a call, such as `prepareCall` or manual commit
  in strict mode

## [x.x.x] (2022-07-28)
- Get schema instead of catalog and simplify get primary keys query (#39)
- Keep using `table_catalog` field to get schema in `getPrimaryKeys()` query for versions <= 3 (#40) (#42)

## [x.x.x] (2019-03-13)
- `information_schema.columns.is_generated` type changed on CrateDB >= 4.0.0

## [x.x.x] (2018-12-06)
- Add support for negative row counts.

## [x.x.x] (2018-07-19)
- Enable `loadBalanceHosts` by default

## [x.x.x] (2018-06-18)
- Do not register `org.postgres.Driver` with DriverManager

## [x.x.x] (2018-03-27)
- Update `getPrimaryKeys()` method in MetaData for CrateDB >= 2.3.0
- Update `getTables()` method to only return tables not views

## [x.x.x] (2017-08-18)
- Fix: Unsupported `DatabaseMetaData` methods returned a row with all values set to
  `null` instead of an empty result with no rows at all
- `getTables()` and `getColumns()` now use SQL-99 compliant `information_schema` columns
- Disable transactions in strict mode

## [x.x.x] (2017-02-03)
- Make `getCrateVersion()` on metadata public
- Re-implement `getMoreResults()` method
- Allow setting autocommit to false in non-strict mode
- Change default value of `assumeMinServerVersion` to 9.5

## [x.x.x] (2016-11-23)
- Implement `table_schema`/`schema_name` version check
- Use `table_schema` instead of `schema_name` with crate >= 0.57
- `PGStatement` / `PGConnection`: throw an exception if an unsupported feature is used

## [x.x.x] (2016-10-25)
- Implement DatabaseMetadata getTables/getColumns methods
- Exclude columns with '[' and '.' from result of getColumns
- Make get/set object to work with maps
- Fix: don't query for column_name in getTables
- Remove crate related tests
- Add support for the crate specific strict mode
- Implement the get schemas metadata method
- Use `Crate` as the database product name
- Implement `getPrimaryKeys()`
- Implement empty resultset
- Adapt metadata methods that return emptyresult
- Update pgtabletypes metadata method
- Update Crate keywords
- Add aliases for Crate -> PG types
- Fix set/get Array issues for use with Crate types
- Implement public `getTypeInfo()` metadata method
- Basic implementation of `get*` functions

