package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const version = "0.1.0"

var errUsage = errors.New("invalid usage")

type App struct {
	Root string
}

func main() {
	root, err := findRoot()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
	if err := os.Chdir(root); err != nil {
		fmt.Fprintln(os.Stderr, "Error: cannot enter repo root:", err)
		os.Exit(1)
	}

	app := &App{Root: root}
	if err := app.run(os.Args[1:]); err != nil {
		if errors.Is(err, errUsage) {
			os.Exit(2)
		}
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

func (a *App) run(args []string) error {
	if len(args) == 0 {
		printRootHelp()
		return nil
	}

	command := args[0]
	rest := args[1:]

	switch command {
	case "help", "-h", "--help":
		if len(rest) > 0 {
			return a.helpFor(rest[0])
		}
		printRootHelp()
		return nil
	case "version", "--version", "-v":
		fmt.Printf("autotrader %s\n", version)
		return nil
	case "build":
		return a.cmdBuild(rest)
	case "up":
		return a.cmdUp(rest)
	case "down":
		return a.cmdDown(rest)
	case "rebuild":
		return a.cmdRebuild(rest)
	case "release":
		return a.cmdRelease(rest)
	case "deploy":
		return a.cmdDeploy(rest)
	case "rollback":
		return a.cmdRollback(rest)
	case "disk":
		return a.cmdDisk(rest)
	case "prune":
		return a.cmdPrune(rest)
	default:
		fmt.Fprintf(os.Stderr, "Unknown command: %s\n\n", command)
		printRootHelp()
		return errUsage
	}
}

func (a *App) helpFor(command string) error {
	switch command {
	case "build":
		printBuildHelp()
	case "up":
		printUpHelp()
	case "down":
		printDownHelp()
	case "rebuild":
		printRebuildHelp()
	case "release":
		printReleaseHelp()
	case "deploy":
		printDeployHelp()
	case "rollback":
		printRollbackHelp()
	case "disk":
		printDiskHelp()
	case "prune":
		printPruneHelp()
	default:
		return fmt.Errorf("unknown command: %s", command)
	}
	return nil
}

func findRoot() (string, error) {
	if root := os.Getenv("AUTOTRADER_ROOT"); root != "" {
		abs, err := filepath.Abs(root)
		if err != nil {
			return "", err
		}
		if !isRepoRoot(abs) {
			return "", fmt.Errorf("AUTOTRADER_ROOT=%s is not an Autotrader checkout", root)
		}
		return abs, nil
	}

	var starts []string
	if exe, err := os.Executable(); err == nil {
		starts = append(starts, filepath.Dir(exe))
	}
	if cwd, err := os.Getwd(); err == nil {
		starts = append(starts, cwd)
	}

	for _, start := range starts {
		dir := start
		for {
			if isRepoRoot(dir) {
				return dir, nil
			}
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}

	return "", errors.New("could not locate the Autotrader repo root; run from the repo or set AUTOTRADER_ROOT")
}

func isRepoRoot(dir string) bool {
	if _, err := os.Stat(filepath.Join(dir, "compose", "trading.yml")); err != nil {
		return false
	}
	if _, err := os.Stat(filepath.Join(dir, "scripts")); err != nil {
		return false
	}
	return true
}

func helpRequested(args []string) bool {
	for _, arg := range args {
		if arg == "-h" || arg == "--help" {
			return true
		}
	}
	return false
}

func onlyHelp(args []string) bool {
	if len(args) == 0 {
		return false
	}
	for _, arg := range args {
		if arg != "-h" && arg != "--help" {
			return false
		}
	}
	return true
}

func printRootHelp() {
	fmt.Print(`autotrader — build, run, release, and deploy the Autotrader stacks

Usage:
  autotrader <command> [options]

Commands:
  build <stack> [service] [--no-cache]   Build images for a stack
  up <stack> [service]                   Start a stack (detached)
  down <stack>                           Stop a stack
  rebuild <service> [--no-cache]         Rebuild one service and restart it
  release [options]                      Build changed images and write .releases/<tag>/
  deploy [options]                       Release (unless --skip-build) and deploy to prod
  rollback [options]                     Switch prod to a previous release
  disk                                   Check free disk space (8 GiB required by release)
  prune [options]                        Remove old release images (local or prod)
  version                                Print the binary version
  help [command]                         Show help for a command

Stacks:
  trading      TimescaleDB, trading bot, optional hotpath console
  platform     backend, llm_service, scraper
  monitoring   Prometheus, Alertmanager, Grafana, autoheal
  tests        test-db and test/backtest/optimizer jobs
  data         IB Gateway and bar puller (separate stack)
  all          build/up/down all applicable stacks

Examples:
  autotrader build trading
  autotrader up all
  autotrader rebuild backend --no-cache
  autotrader release --tag 20261124-1200-abc1234
  autotrader deploy --tag 20261124-1200-abc1234
  autotrader rollback --previous
  autotrader disk
  autotrader prune --keep 3 --yes

Environment:
  ENV_FILE          Compose env file (default: .env; deploy defaults to <root>/.env)
  HOTPATH_CONSOLE   Include the hotpath console profile (default: 1)
  AUTOTRADER_ROOT   Override repo-root detection

Run "autotrader <command> --help" for command-specific options and examples.
`)
}

func printBuildHelp() {
	fmt.Print(`Usage: autotrader build <stack> [service] [--no-cache]

Build images for a stack using its dev build overlay. Monitoring builds only
its own images (alert); upstream services are skipped.

Stacks: trading, platform, tests, monitoring, data, all

Examples:
  autotrader build trading
  autotrader build platform backend
  autotrader build all --no-cache
`)
}

func printUpHelp() {
	fmt.Print(`Usage: autotrader up <stack> [service]

Start a stack in the background and wait for nothing but container creation.
Creates the shared "autotrader" network when needed.

Stacks: trading, platform, monitoring, tests, data, all

  all     starts trading, then platform, then monitoring
  tests   defaults to test-db; run test jobs with rebuild or docker compose run
  data    defaults to tws; see scripts/data_puller/README.md for the puller

Examples:
  autotrader up all
  autotrader up trading
  autotrader up data tws
`)
}

func printDownHelp() {
	fmt.Print(`Usage: autotrader down <stack>

Stop a stack. "all" stops monitoring, then platform, then trading.

Stacks: trading, platform, monitoring, tests, data, all

Examples:
  autotrader down all
  autotrader down trading
  autotrader down tests
`)
}

func printRebuildHelp() {
	fmt.Print(`Usage: autotrader rebuild <service> [--no-cache]

Rebuild one service and restart its stack. Databases (db, test-db) and the
upstream monitoring services (prometheus, alertmanager, grafana, autoheal) are
restarted without a build; alert is rebuilt.

Services: trading-bot, db, hotpath-console,
          backend, llm_service, scraper,
          test-trading-bot, test-db, backtester, optimizer,
          prometheus, alertmanager, alert, grafana, autoheal,
          tws, pull-1min

Examples:
  autotrader rebuild backend
  autotrader rebuild trading-bot --no-cache
`)
}

func printDiskHelp() {
	fmt.Print(`Usage: autotrader disk

Report free space on the filesystem that holds the repo and whether it meets the
8 GiB minimum required by "autotrader release". Exits non-zero when space is low.

Examples:
  autotrader disk
`)
}

func printPruneHelp() {
	fmt.Print(`Usage: autotrader prune [--keep N] [--yes] [--dry-run] [--remote]

Remove old release images matching rusty_trader/<service>:YYYYMMDD-HHMM-sha.
The newest N tags per service are kept (default 2 = current + 1 previous).

Options:
  --keep N     Keep the newest N release tags per service (default: 2 = current + 1 previous)
  --yes        Remove without prompting
  --dry-run    List images that would be removed; change nothing
  --remote     Prune on prod over SSH instead of the local Docker daemon

Examples:
  autotrader prune
  autotrader prune --keep 5 --yes
  autotrader prune --remote --dry-run
`)
}

func printReleaseHelp() {
	fmt.Print(`Usage: autotrader release [--tag TAG] [--without-console] [--with-console]
                          [--with-platform] [--allow-dirty] [--dry-run]
                          [--reuse-latest]

Build only the deployable images whose build inputs changed since the previous
release bundle, then assemble the runtime bundle in .releases/<tag>/. The bundle
contains compose files, runtime infra config, image/source manifests, and TAG.
It never contains .env or config.ini; "autotrader deploy" copies those to the
prod shared/ directory.

The default release builds trading-bot, hotpath-console, and the monitoring
alert bot. The platform stack (backend, llm_service, scraper) is opt-in.

Options:
  --tag TAG        Release tag (default: YYYYMMDD-HHMM-<git-short-sha>)
  --with-console   Include hotpath-console (default)
  --without-console  Exclude hotpath-console
  --with-platform  Also build backend, llm_service, and scraper (default: no)
  --without-platform  Skip the platform images (default)
  --allow-dirty    Release with uncommitted changes
  --dry-run        Print which images would be built or reused; change nothing
  --reuse-latest   Bootstrap only: tag existing :latest images instead of building

Examples:
  autotrader release
  autotrader release --tag 20261124-1200-abc1234
  autotrader release --without-console
  autotrader release --with-platform
  autotrader release --dry-run
`)
}

func printDeployHelp() {
	fmt.Print(`Usage: autotrader deploy [options]

Build a release (unless --skip-build), push it to prod, copy the release .env
and IB Gateway config.ini to /opt/autotrader/shared/, switch current, and start
the stacks in order: trading -> monitoring. The platform stack is only started
with --with-platform (default: not deployed).

Options:
  --tag TAG             Release tag (default: generated by release)
  --skip-build          Deploy an existing .releases/<tag> bundle
  --with-console        Start hotpath-console on prod (default)
  --without-console     Do not start hotpath-console; stop it if running
  --with-platform       Also build and start backend, llm_service, scraper
  --without-platform    Do not deploy the platform stack; stop it if running (default)
  --env-file PATH       Source .env to copy to prod (default: ./.env)
  --ibc-config PATH     Source IB Gateway config.ini
  --alertmanager PATH   Copy a real Alertmanager config to prod
  --no-sync-env         Do not copy/replace prod shared/.env
  --no-sync-ibc         Do not copy/replace prod shared/ib-gateway/config.ini
  --no-health           Skip the HTTP health wait
  --keep-images N       Keep the newest N release images per service (default: 2 = current + 1 previous)
  --prune-images        Delete older release images without asking
  --no-prune-images     Keep all release images
  --allow-dirty         Release with uncommitted changes
  --dry-run             Print remote actions without changing prod
  -h, --help            Show this help

Environment overrides: SSH_TARGET, SSH_KEY, REMOTE_DIR, ENV_FILE,
IBC_CONFIG_SOURCE, HOTPATH_CONSOLE, DEPLOY_PLATFORM, TAG, KEEP_IMAGES,
PRUNE_IMAGES.

Examples:
  autotrader deploy
  autotrader deploy --tag 20261124-1200-abc1234
  autotrader deploy --without-console
  autotrader deploy --with-platform
  autotrader deploy --dry-run
`)
}

func printRollbackHelp() {
	fmt.Print(`Usage: autotrader rollback [--previous | --tag TAG]
                            [--with-console|--without-console]
                            [--with-platform|--without-platform] [--dry-run]

Switch /opt/autotrader/current and IMAGE_TAG in shared/.env to an existing
release, then restart the stacks. Images are not transferred; they must already
be loaded on prod. The platform stack is only started with --with-platform.

Options:
  --previous        Use the release before the current one (default)
  --tag TAG         Roll back to a specific release directory
  --with-console    Start hotpath-console (default)
  --without-console Do not start hotpath-console
  --with-platform   Also start backend, llm_service, scraper
  --without-platform  Do not start the platform stack (default)
  --dry-run         Print remote actions without changing prod
  -h, --help        Show this help

Examples:
  autotrader rollback
  autotrader rollback --previous
  autotrader rollback --with-platform
  autotrader rollback --tag 20261123-2339-81ca570
`)
}

func envDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func envBool01(key string) (string, error) {
	value := envDefault(key, "1")
	if value != "0" && value != "1" {
		return "", fmt.Errorf("%s must be 0 or 1", key)
	}
	return value, nil
}

func consoleEnabled() bool {
	return os.Getenv("HOTPATH_CONSOLE") != "0"
}

func needValue(args []string, i int, option string) (string, error) {
	if i+1 >= len(args) {
		return "", fmt.Errorf("%s requires a value", option)
	}
	return args[i+1], nil
}

func unexpected(arg string) error {
	return fmt.Errorf("unexpected argument: %s", arg)
}

func unknownOption(arg string) error {
	return fmt.Errorf("unknown option: %s", arg)
}

func splitLines(text string) []string {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	var lines []string
	for _, line := range strings.Split(text, "\n") {
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}
