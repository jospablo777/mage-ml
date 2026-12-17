# MageML on Windows

MageML runs on Linux and macOS. On Windows it runs inside **WSL 2** (a Linux distribution
under Windows); there are no native Windows builds of its engine or Rust tools.

1. Install WSL 2 with a distribution such as Ubuntu (`wsl --install -d Ubuntu` in an
   administrator terminal), restart, and open the Ubuntu shell.
2. Inside that shell, follow the Linux steps of SKILL.md: uv, MageML, then R or Rust as
   needed (`mageml-run-on-linux` for distribution packages).
3. `uv run mage start my_project`, then open http://localhost:6789 in the Windows browser:
   WSL forwards localhost.

## Keep the project inside Linux

- **Put projects under the Linux home** (`~/projects/...`), not under `/mnt/c/...`. Files on
  the Windows drive are many times slower to read from Linux, and file watching misses
  changes there.
- Edit with an editor that opens WSL folders, or with the MageML editor itself.
- **Line endings**: Git on Windows may turn `\n` into `\r\n`. Clone inside WSL, or set
  `git config --global core.autocrlf input`, so shell scripts and YAML keep `\n`.

## Memory, disk and Docker

- WSL takes up to half of the machine's memory by default. Set a limit in
  `%UserProfile%\.wslconfig` (`[wsl2]`, `memory=12GB`) when MageML and Docker share it.
- WSL's disk grows and doesn't shrink by itself; free MageML's caches first
  (`mageml-free-disk-space`).
- Docker: a Docker engine inside the distribution, or a desktop app with WSL integration
  turned on for it. Check with `docker info` from the WSL shell.

## Gotchas

- **Two Pythons**: a Windows Python and the WSL one don't share packages. Run `uv` and
  `mage` from the WSL shell only.
- **Sleep**: Windows sleep pauses WSL and the scheduler with it, as on a Mac
  (`mageml-run-on-macos`, Long runs and sleep). Keep scheduled work on a server.
- **Paths in settings** are Linux paths (`/home/ana/data`), never `C:\...`.
