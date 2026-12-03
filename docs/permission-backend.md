# Permission backend

Storage API uses Platform Auth for permissions by default. Enable Admin only
after it serves the same Storage grants as Auth.

Set `platform.useAdminPermissions` to `true` to use Platform Admin for permissions.
Configure `platform.adminUrl` with the base URL of Platform Admin.
Keep `platform.authUrl` configured for request authentication. Set
`platform.useAdminPermissions` to `false` to restore Platform Auth for permissions.
