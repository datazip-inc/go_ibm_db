# IBM clidriver for OLake's db2 driver

This release holds IBM's Data Server Driver for ODBC and CLI, the "clidriver", exactly as IBM publishes it.

OLake's db2 source driver compiles against it. `make prepare.db2` in [datazip-inc/olake-go](https://github.com/datazip-inc/olake-go) downloads the file for the build host from this release, through `CLIDRIVER_URL` in `drivers/db2/driver.mk`.

| File | Platform | Version | sha256 |
|---|---|---|---|
| `linuxx64_odbc_cli.tar.gz` | Linux x86-64 | 12.1.4 | `77b754d19be2cd5c55f6feb8bd951c2b17aa6646289944855612c5a2ac555f55` |
| `macarm64_odbc_cli.tar.gz` | macOS arm64 | 12.1.4 | `188adacc6a6efd2381f5315bac16b42f0c719ea8c2fce0a1f7a8950e68f84011` |
| `macos64_odbc_cli.tar.gz` | macOS x86-64 | 11.5.9 | `8422b3ec74564ab737fc7a3caf173ab378d4654d1f2093bfca7db0a93ce154d8` |

## Source

The files are copies of `clidriver/*_odbc_cli.tar.gz` in IBM's repository [ibmdb/db2drivers](https://github.com/ibmdb/db2drivers) at commit `357e6081de0b2f794f18b5490e6cab6b1b84340a`.

## License

IBM licenses the driver. The terms are inside each archive under `clidriver/license/`.

## Publishing a newer version

1. Download the three files from `ibmdb/db2drivers` and put their sha256 values in this README.
2. Commit the README alone, with no parent commit, and push that commit to a new tag named `clidriver-v<version>`. The prefix keeps Go from reading the tag as a version of the `go_ibm_db` module.
3. Create a release on that tag with the three files, not marked as latest.
4. Set `CLIDRIVER_URL` in olake-go to the new release's download URL.
