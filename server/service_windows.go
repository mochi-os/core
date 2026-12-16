// Mochi server: Windows Service Control Manager integration.
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// Under the SCM, Execute runs main_serve in a goroutine and translates SCM
// Stop/Shutdown into pushes on shutdown_request. Interactive mode falls through
// to the normal main_serve path, same as Unix.

//go:build windows

package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/windows/svc"
	"golang.org/x/sys/windows/svc/eventlog"
)

const windows_service_name = "mochi-server"

type mochi_service struct{}

// windows_service_hint is the WaitHint, in milliseconds, the service reports
// as it starts, before it reports itself running.
const windows_service_hint = 30 * 1000

// Execute is the SCM control loop. Returns when the service is fully stopped.
//
// The service reports itself running, accepting a stop and a shutdown, before
// main_serve starts, and so before the data and cache directories are locked:
// the service manager refuses a stop to a service still starting
// (ERROR_SERVICE_CANNOT_ACCEPT_CTRL), and a first lock of a large tree can
// run for minutes, which a repair, an upgrade or `sc stop` would otherwise
// fail on. A stop or a shutdown during the lock ends it at the next step a
// later start finishes (directories_stopping), and main_serve returns. Nothing
// is served until the lock is done.
func (m *mochi_service) Execute(args []string, r <-chan svc.ChangeRequest, status chan<- svc.Status) (svcSpecificEC bool, exitCode uint32) {
	const accept = svc.AcceptStop | svc.AcceptShutdown

	status <- svc.Status{State: svc.StartPending, WaitHint: windows_service_hint}
	status <- svc.Status{State: svc.Running, Accepts: accept}

	done := make(chan int, 1)
	go func() {
		done <- main_serve()
	}()

	for {
		select {
		case c := <-r:
			switch c.Cmd {
			case svc.Interrogate:
				// Repeating the status twice is the standard pattern — some SCM
				// versions miss the first send right after Interrogate.
				status <- c.CurrentStatus
				time.Sleep(100 * time.Millisecond)
				status <- c.CurrentStatus
			case svc.Stop, svc.Shutdown:
				status <- svc.Status{State: svc.StopPending}
				directories_stopping.Store(true)
				select {
				case shutdown_request <- 0:
				default:
					// already requested
				}
				code := <-done
				status <- svc.Status{State: svc.Stopped}
				return false, uint32(code)
			}
		case code := <-done:
			// main_serve exited on its own (e.g. config error during startup).
			status <- svc.Status{State: svc.Stopped}
			return false, uint32(code)
		}
	}
}

// windows_service_run hands off to the SCM if we were launched as a service.
// Returns true after svc.Run returns (whether successfully or with an error)
// so main() knows not to fall through to the interactive path.
func windows_service_run() bool {
	is_service, err := svc.IsWindowsService()
	if err != nil || !is_service {
		return false
	}
	if err := svc.Run(windows_service_name, &mochi_service{}); err != nil {
		// SCM logs are inaccessible here; write to stderr so a manual
		// `mochi-server.exe` invocation surfaces the problem.
		log.Printf("Windows service handler exited with error: %v", err)
	}
	return true
}

// windows_service_redirect_logs sends stdout/stderr to a file so the SCM
// (which has no console) can still produce a log. No-op when running
// interactively (a console is attached) — preserves the dev experience.
func windows_service_redirect_logs() {
	is_service, err := svc.IsWindowsService()
	if err != nil || !is_service {
		return
	}
	log_dir := filepath.Join(data_dir, "logs")
	if err := os.MkdirAll(log_dir, 0o755); err != nil {
		return
	}
	path := filepath.Join(log_dir, "mochi-server.log")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	// Assigning os.Stdout is enough: log_writer, which stamps each line with
	// the time, writes through fmt.Print. A log.SetOutput(f) here replaced that
	// writer, and with SetFlags(0) the service log then had no times at all.
	os.Stdout = f
	os.Stderr = f
}

// windows_service_event writes message, a failure that stops the service
// before windows_service_redirect_logs has given it a log file, to the Windows
// Application event log, where the service's operator can read it. No-op when
// running interactively, where the console shows it. The mochi-server source
// is not registered, so Event Viewer puts a note that it has no description
// ahead of the message. One past what an event carries is written as
// numbered events (main_event_parts), and a part that cannot be written is
// followed by a short event saying so, with why.
func windows_service_event(message string) {
	is_service, err := svc.IsWindowsService()
	if err != nil || !is_service {
		return
	}
	events, err := eventlog.Open(windows_service_name)
	if err != nil {
		return
	}
	defer events.Close()
	parts := main_event_parts(message, main_event_limit)
	for index, part := range parts {
		if err := events.Error(1, part); err != nil {
			events.Error(2, fmt.Sprintf("part %d of %d of the failure that stopped the service could not be written to the event log (%v); the server's log file, once it has one, holds it", index+1, len(parts), err))
		}
	}
}
