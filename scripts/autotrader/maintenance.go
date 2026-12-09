package main

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

var releaseImagePattern = regexp.MustCompile(`^rusty_trader/[^:]+:[0-9]{8}-[0-9]{4}-[0-9a-f]+$`)

func (a *App) cmdDisk(args []string) error {
	if onlyHelp(args) || helpRequested(args) {
		printDiskHelp()
		return nil
	}
	if len(args) > 0 {
		if strings.HasPrefix(args[0], "-") {
			return unknownOption(args[0])
		}
		return unexpected(args[0])
	}

	freeKB, err := freeDiskKB(a.Root)
	if err != nil {
		return err
	}

	fmt.Printf("Path:     %s\n", a.Root)
	fmt.Printf("Free:     %.1f GiB (%d MiB)\n", float64(freeKB)/1024/1024, freeKB/1024)
	fmt.Printf("Required: 8.0 GiB (%d MiB)\n", minFreeKB/1024)

	if freeKB < minFreeKB {
		fmt.Fprintln(os.Stderr, "Not enough free disk space. Free space first, for example:")
		fmt.Fprintln(os.Stderr, "  sudo docker builder prune -af")
		fmt.Fprintln(os.Stderr, "  sudo docker image prune -f")
		return fmt.Errorf("not enough free disk space: %d MiB available, 8 GiB required", freeKB/1024)
	}

	fmt.Println("OK: enough space to build a release.")
	return nil
}

func (a *App) cmdPrune(args []string) error {
	if onlyHelp(args) || helpRequested(args) {
		printPruneHelp()
		return nil
	}

	keep := 2
	yes := false
	dryRun := false
	remoteMode := false

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--keep":
			value, err := needValue(args, i, "--keep")
			if err != nil {
				return err
			}
			keep, err = strconv.Atoi(value)
			if err != nil {
				return fmt.Errorf("--keep must be a positive integer")
			}
			i++
		case "--yes", "-y":
			yes = true
		case "--dry-run":
			dryRun = true
		case "--remote":
			remoteMode = true
		default:
			if len(args[i]) > 0 && args[i][0] == '-' {
				return unknownOption(args[i])
			}
			return unexpected(args[i])
		}
	}
	if keep < 1 {
		return fmt.Errorf("--keep must be a positive integer")
	}

	mode := "ask"
	if yes {
		mode = "yes"
	}

	if remoteMode {
		sshKey, err := findSSHKey()
		if err != nil {
			return err
		}
		remote := &Remote{Target: envDefault("SSH_TARGET", "trader@10.10.10.13"), Key: sshKey}
		pruneImages(
			func() (string, error) {
				return remote.Output("sudo -n docker image ls --format '{{.Repository}}:{{.Tag}}'")
			},
			func(image string) bool {
				return remote.RunQuiet("sudo -n docker image rm " + shellQuote(image))
			},
			keep,
			mode,
			dryRun,
		)
		return nil
	}

	docker, err := detectDocker()
	if err != nil {
		return err
	}
	pruneImages(
		func() (string, error) {
			return docker.output("image", "ls", "--format", "{{.Repository}}:{{.Tag}}")
		},
		func(image string) bool {
			return docker.RemoveQuiet(image)
		},
		keep,
		mode,
		dryRun,
	)
	return nil
}

func pruneImages(list func() (string, error), remove func(string) bool, keep int, mode string, dryRun bool) {
	if mode == "no" {
		return
	}

	text, err := list()
	if err != nil {
		return
	}
	images := oldReleaseImages(text, keep)
	if len(images) == 0 {
		return
	}

	fmt.Println()
	if dryRun {
		fmt.Printf("DRY-RUN: would remove these images (keeping the newest %d per service):\n", keep)
	} else {
		fmt.Printf("Old release images (keeping the newest %d per service):\n", keep)
	}
	for _, image := range images {
		fmt.Printf("  %s\n", image)
	}

	if dryRun {
		return
	}

	if mode == "ask" {
		if !confirm("Remove these images? [Y/n] ") {
			fmt.Println("Keeping old images.")
			return
		}
	}

	for _, image := range images {
		if remove(image) {
			fmt.Printf("Removed %s\n", image)
		} else {
			fmt.Printf("Skipped %s (in use or already missing)\n", image)
		}
	}
}

func oldReleaseImages(text string, keep int) []string {
	byRepo := make(map[string][]string)
	for _, line := range splitLines(text) {
		if !releaseImagePattern.MatchString(line) {
			continue
		}
		repo, tag, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		byRepo[repo] = append(byRepo[repo], tag)
	}

	var repos []string
	for repo := range byRepo {
		repos = append(repos, repo)
	}
	sort.Strings(repos)

	var old []string
	for _, repo := range repos {
		tags := byRepo[repo]
		sort.Sort(sort.Reverse(sort.StringSlice(tags)))
		if len(tags) <= keep {
			continue
		}
		for _, tag := range tags[keep:] {
			old = append(old, repo+":"+tag)
		}
	}
	return old
}
