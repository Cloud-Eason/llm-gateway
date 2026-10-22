// Package migrations 把 SQL 迁移文件打包进二进制，部署时不需要额外分发 SQL 文件。
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
