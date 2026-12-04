# Free the room old builds take

*Find what MageML keeps on your machine, see what can go, and remove it without touching what a build, run or worker uses.*

Rust blocks and Python workers leave builds and environments on your machine as you edit
them; after a few weeks they can take tens of gigabytes. This tutorial measures them and
frees what is no longer used. Reference: [Disk use](disk-use.md).

## 1. Measure

```bash
mage storage show
```

Each line is an area, its size and how much of it can go. Add `--project` to include a
project's run folders and block outputs.

## 2. See why each item can go

```bash
mage storage show --items
```

`[x]` marks what can go, with the reason: a block not built for 30 days, an environment whose
worker definition is gone. Items without the mark stay, such as an environment in use.

## 3. Check before removing

```bash
mage storage clean --dry-run
```

It says how much would go and removes nothing.

## 4. Remove it

```bash
mage storage clean
```

Blocks whose builds went are built again when they run; the dependencies they share stay,
unless you add `--all`. Measure again to see the room freed:

```bash
mage storage show
```
