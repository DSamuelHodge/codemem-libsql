# codemem-libsql

libSQL/Turso storage layer for codemem — transactional writes, native vec0, optional team sync.

## Features

- **Transactional writes** — every checkpoint/memory write is wrapped in a transaction
- **Native vector search** — vec0 for hybrid FTS5 + vector embeddings
- **Team sync** — optional Turso embedded replica for multi-user collaboration
- **Migration support** — upgrade from codemem, opencode-mem, or MiMoCode

## Installation

### Via npm plugin (recommended)

Add to your `opencode.json`:

```json
{
  "$schema": "https://opencode.ai/config.json",
  "plugin": ["codemem-libsql"]
}
```

OpenCode installs it automatically via Bun at startup.

### As a local file

Copy `dist/plugin/index.js` to `.opencode/plugins/codemem-libsql.js`

## Quick Start

```bash
# Install dependencies
npm install

# Build
npm run build

# Run tests
npm test
```

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `CODEMEM_DB` | `~/.config/codemem/memory.db` | Local libSQL file path |
| `TURSO_URL` | — | Turso remote primary URL (enables team sync) |
| `TURSO_TOKEN` | — | Turso auth token |
| `CODEMEM_EMBED_URL` | — | Local embedding endpoint |

See [INSTALL.md](./INSTALL.md) for full configuration details.

## License

MIT
