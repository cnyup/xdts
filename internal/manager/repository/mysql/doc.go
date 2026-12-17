// Package mysql persists manager-owned state in typed MySQL domain tables.
// A Repository runs synchronously in one manager owner and keeps independent
// committed rows; workers do not access its transaction or cache fields.
package mysql
