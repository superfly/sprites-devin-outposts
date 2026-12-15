# Devin Outposts on Fly.io and Sprites

A reference orchestrator that runs [Devin Outposts](https://docs.devin.ai/cloud/outposts/overview) sessions in [Sprites](https://sprites.dev/). Each Devin session gets its own Sprite, and Devin's commands, file edits and repository operations run there. The agent loop and inference stay in Devin's cloud.

Sprites are persistent. A session that sleeps keeps its Sprite, so when it resumes it finds its checkouts, uncommitted work and installed dependencies where it left them. There is no archive to upload or restore.

## How it works

The orchestrator is one always-on Fly Machine. It watches the outpost's queue and, for each waiting session:

1. Claims the session with its acceptor id.
2. Forks the session's Sprite, `outpost-<session id>`, from a checkpoint of a template Sprite. The template already holds `devin-remote` and anything `TEMPLATE_SETUP` installs, so a fork starts in a few seconds.
3. Maps the session's `spec.network_policy` to a Sprites network policy.
4. Runs `devin-remote serve` as the Sprite service `devin-remote`, following the [spawn contract](https://docs.devin.ai/cloud/outposts/reference#spawn-contract): a clean environment, a per-session `DEVIN_REMOTE_STATE_DIR`, and the connect token in a `0600` file, never in the service definition.
5. Renews the claim before its deadline, and holds the Sprite awake with a keep-awake lease while the session runs.

When a session **suspends**, the orchestrator removes the service, releases the claim and lets the Sprite go to sleep. A **resume** claims the session again and starts the worker in the same Sprite. If the Sprite was deleted, Devin shows an operator message asking the user to start a new session. When a session **terminates**, its Sprite is deleted. A failed provision releases the claim and deletes any Sprite it created. When a session leaves the queue, the orchestrator stops its worker and retains the Sprite according to `IDLE_SPRITE_TTL_HOURS`.

Devin puts an idle session to sleep after a few minutes, and a sleeping session leaves the queue. If it is terminated while asleep, the orchestrator never sees the termination, so its Sprite is deleted only when `IDLE_SPRITE_TTL_HOURS` runs out. A longer TTL keeps sleeping sessions resumable for longer; a shorter one cleans up sooner. A session woken after its Sprite was deleted starts over in a new Sprite, or, when Devin marks the wake as a resume, gets a message asking the user to start a new session.

Devin tracks claims by acceptor id. The orchestrator records the outpost and session in each session Sprite's Sprites 2 `external_group_id` and checks the current queue entry before collecting the Sprite. It adopts older template forks when serving or finishing the matching session. Older Sprites whose sessions already left the queue need manual cleanup because their ownership cannot be established.

## Deploy

You need [`flyctl`](https://fly.io/docs/flyctl/install/) v0.5.34 or later, a Devin account with Outposts (Pro, Max or Teams), and a Sprites organization on Sprites 2, which the orchestrator needs for fork.

1. In Devin, open **Settings → Environment → Outposts** and create a shared Linux outpost. Copy its token, or create a v3 service-user token with **Outposts write**.
2. Create a Sprites token limited to the `outpost-` prefix, so the orchestrator cannot touch any other Sprite:

   ```sh
   fly tokens create sprites --org my-org --name devin-outposts --name-prefix outpost-
   ```

   Use the printed token as `SPRITE_TOKEN`. Revoking `devin-outposts` in the organization's Sprites tokens revokes it.
3. Configure and deploy from a checkout of this repository:

```sh
git clone https://github.com/superfly/sprites-devin-outposts.git
cd sprites-devin-outposts
fly launch --no-deploy
fly secrets set OUTPOST=my-outpost DEVIN_OUTPOSTS_TOKEN=... SPRITE_TOKEN=...
fly deploy
fly scale count 1
```

Run exactly one Machine: a second one would share the acceptor id. Start a session in Devin Cloud on your outpost, or in Slack with `!outpost my-outpost`. See the Sprites with `fly sprites list --org my-org`, and connect to one with `fly sprites console --org my-org -s outpost-<session id>`. The `sprite` CLI doesn't work with Sprites 2.

## Configuration

| Variable | Default | Description |
| - | - | - |
| `OUTPOST` | required | Outpost name or id (`outpost_env-...`). |
| `DEVIN_OUTPOSTS_TOKEN` | required | Token with the Outposts write scope. |
| `SPRITE_TOKEN` | required | Sprites token, ideally restricted to `SPRITE_PREFIX`. |
| `ACCEPTOR_ID` | `sprites-$FLY_APP_NAME` | Claim identity. Unique in the Devin account, stable for this install. |
| `SPRITE_PREFIX` | `outpost-` | Prefix of every Sprite the orchestrator makes. |
| `TEMPLATE_SPRITE` | `<prefix>template` | The Sprite session Sprites are forked from. |
| `TEMPLATE_SETUP` | empty | Shell commands run once in the template's worker directory before its checkpoint, such as `git clone https://github.com/acme/app repos/app`. Changing it makes a new checkpoint; existing Sprites keep working. |
| `MAX_CONCURRENT_SESSIONS` | `10` | Sessions served at once. The rest wait in the queue. |
| `IDLE_SPRITE_TTL_HOURS` | `24` | Delete Sprites of sessions no longer served after this long unused. `0` keeps them. |
| `WORKER_START_LIMIT` | `5` | Release a session whose worker failed to start this many times. |

## Network policy

A session's security profile can restrict its network access. The orchestrator maps it to the Sprite's network policy and always allows the outpost gateway, `static.devin.ai` and `api.devin.ai`. Destinations Sprites cannot express fail closed:

- Hostnames become domain rules. `*` works as a whole leading label (`*.example.com`) or alone; other globs are blocked.
- IPv4 addresses and CIDRs are allowed on TCP 443 and 80.
- IPv6 destinations are blocked.

## Personal outposts

You don't need the orchestrator for a personal outpost. In any Sprite:

```sh
curl -fsSL https://cli.devin.ai/install.sh | bash
devin auth login
mkdir -p ~/outpost && cd ~/outpost
devin worker start --outpost=my-sprite
```

Run it as a Sprite service so it survives the console session, and keep the Sprite awake while it serves.

## Limitations

- Linux only. Sprites does not run macOS or Windows outposts.
- `spec.image` (prebuilt organization images) is ignored. Sessions run in the template, as an orchestrator that ignores the field is allowed to.
- Browser and computer-use features need Chrome and a display in the template, which `TEMPLATE_SETUP` can install.

## Development

```sh
uv sync
uv run ruff format --check && uv run ruff check
uv run pyrefly check
uv run pytest
```

## Security

Report vulnerabilities to security@fly.io, not in a public issue. See [Fly.io's security policy](https://docs.fly.io/security).

## License

Copyright 2026 Fly.io, Inc. Licensed under the Apache License, Version 2.0. See [LICENSE](./LICENSE).
