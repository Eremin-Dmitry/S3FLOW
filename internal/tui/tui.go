package tui

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"golang.org/x/term"
)

type Action string

const (
	ActionPause  Action = "pause"
	ActionResume Action = "resume"
	ActionRetry  Action = "retry"
	ActionCancel Action = "cancel"
)

type Entry struct {
	Job          jobs.Job
	SessionState string
	SessionPID   int
	Concurrency  int
	Source       string
	Destination  string
}

type Backend interface {
	Snapshot(context.Context) ([]Entry, error)
	Apply(context.Context, Action, jobs.ID) error
}

type Options struct {
	Interval time.Duration
	Color    bool
	Once     bool
	Width    int
	Height   int
}

func DefaultOptions() Options {
	return Options{
		Interval: 250 * time.Millisecond,
		Color:    true,
		Width:    100,
		Height:   30,
	}
}

func (options Options) normalized() (Options, error) {
	defaults := DefaultOptions()
	if options.Interval == 0 {
		options.Interval = defaults.Interval
	}
	if options.Interval < 50*time.Millisecond {
		return Options{}, errors.New("TUI refresh interval cannot be below 50ms")
	}
	if options.Width == 0 {
		options.Width = defaults.Width
	}
	if options.Height == 0 {
		options.Height = defaults.Height
	}
	if options.Width < 40 || options.Height < 10 {
		return Options{}, errors.New("TUI dimensions are too small")
	}
	return options, nil
}

func Run(
	ctx context.Context,
	input *os.File,
	output io.Writer,
	backend Backend,
	options Options,
) error {
	if ctx == nil {
		return errors.New("TUI context is nil")
	}
	if input == nil || output == nil || backend == nil {
		return errors.New("TUI input, output and backend are required")
	}
	normalized, err := options.normalized()
	if err != nil {
		return err
	}
	if normalized.Once {
		entries, err := backend.Snapshot(ctx)
		if err != nil {
			return err
		}
		_, err = io.WriteString(output, Render(Model{
			Entries: entries,
			Width:   normalized.Width,
			Height:  normalized.Height,
			Color:   normalized.Color,
		}))
		return err
	}

	outputFile, ok := output.(*os.File)
	if !ok ||
		!term.IsTerminal(int(input.Fd())) ||
		!term.IsTerminal(int(outputFile.Fd())) {
		return errors.New("interactive TUI requires terminal stdin and stdout; use --once for plain output")
	}
	previousState, err := term.MakeRaw(int(input.Fd()))
	if err != nil {
		return fmt.Errorf("enable raw terminal mode: %w", err)
	}
	defer term.Restore(int(input.Fd()), previousState)
	_, _ = io.WriteString(output, "\x1b[?1049h\x1b[?25l")
	defer io.WriteString(output, "\x1b[?25h\x1b[?1049l")

	keys := make(chan byte, 16)
	readErrors := make(chan error, 1)
	go readKeys(input, keys, readErrors)
	ticker := time.NewTicker(normalized.Interval)
	defer ticker.Stop()

	model := Model{
		Width:  normalized.Width,
		Height: normalized.Height,
		Color:  normalized.Color,
	}
	refresh := func() error {
		entries, err := backend.Snapshot(ctx)
		if err != nil {
			model.Message = "refresh failed: " + err.Error()
		} else {
			model.Entries = entries
			model.Selected = preserveSelection(model.Selected, model.SelectedJobID, entries)
			if len(entries) > 0 {
				model.SelectedJobID = entries[model.Selected].Job.ID
			} else {
				model.SelectedJobID = ""
				model.Selected = 0
			}
		}
		if width, height, sizeErr := term.GetSize(int(outputFile.Fd())); sizeErr == nil {
			if width >= 40 {
				model.Width = width
			}
			if height >= 10 {
				model.Height = height
			}
		}
		_, writeErr := io.WriteString(output, "\x1b[H\x1b[2J"+Render(model))
		return writeErr
	}
	if err := refresh(); err != nil {
		return err
	}

	escapeState := 0
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-readErrors:
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		case <-ticker.C:
			if err := refresh(); err != nil {
				return err
			}
		case key := <-keys:
			if key == 3 || key == 'q' {
				return nil
			}
			if key == 27 {
				escapeState = 1
				continue
			}
			if escapeState == 1 && key == '[' {
				escapeState = 2
				continue
			}
			if escapeState == 2 {
				escapeState = 0
				switch key {
				case 'A':
					moveSelection(&model, -1)
				case 'B':
					moveSelection(&model, 1)
				}
				if err := refresh(); err != nil {
					return err
				}
				continue
			}
			escapeState = 0
			switch key {
			case 'j':
				moveSelection(&model, 1)
			case 'k':
				moveSelection(&model, -1)
			case 'p', 'r', 'c':
				if len(model.Entries) == 0 {
					model.Message = "no job selected"
					break
				}
				entry := model.Entries[model.Selected]
				action, actionErr := actionForKey(key, entry.Job.Status)
				if actionErr != nil {
					model.Message = actionErr.Error()
					break
				}
				if err := backend.Apply(ctx, action, entry.Job.ID); err != nil {
					model.Message = fmt.Sprintf("%s failed: %v", action, err)
				} else {
					model.Message = fmt.Sprintf("%s requested for %s", action, entry.Job.ID)
				}
			}
			if err := refresh(); err != nil {
				return err
			}
		}
	}
}

type Model struct {
	Entries       []Entry
	Selected      int
	SelectedJobID jobs.ID
	Message       string
	Width         int
	Height        int
	Color         bool
}

func Render(model Model) string {
	width := model.Width
	if width < 40 {
		width = 40
	}
	height := model.Height
	if height < 10 {
		height = 10
	}
	var result strings.Builder
	title := "s3flow transfers"
	result.WriteString(style(title, "\x1b[1;36m", model.Color))
	result.WriteString("  ")
	result.WriteString(fmt.Sprintf("%d job(s)", len(model.Entries)))
	result.WriteByte('\n')
	result.WriteString(strings.Repeat("─", min(width, 120)))
	result.WriteByte('\n')
	result.WriteString("  ID                 DIR       STATUS       PROGRESS                  SESSION\n")

	maxRows := height - 10
	if maxRows < 1 {
		maxRows = 1
	}
	start := 0
	if model.Selected >= maxRows {
		start = model.Selected - maxRows + 1
	}
	end := min(len(model.Entries), start+maxRows)
	for index := start; index < end; index++ {
		entry := model.Entries[index]
		marker := " "
		if index == model.Selected {
			marker = "›"
		}
		id := truncateMiddle(string(entry.Job.ID), 18)
		progress := progressView(entry.Job, 12)
		sessionState := entry.SessionState
		if sessionState == "" {
			sessionState = "foreground"
		} else if entry.SessionPID > 0 {
			sessionState += ":" + fmt.Sprintf("%d", entry.SessionPID)
		}
		if entry.Concurrency > 0 {
			sessionState += fmt.Sprintf(" c=%d", entry.Concurrency)
		}
		status := fmt.Sprintf("%-12s", entry.Job.Status)
		status = styleStatus(status, entry.Job.Status, model.Color)
		line := fmt.Sprintf(
			"%s %-18s  %-8s  %s %s  %s",
			marker,
			id,
			entry.Job.Direction,
			status,
			progress,
			sessionState,
		)
		result.WriteString(truncateRight(line, width))
		result.WriteByte('\n')
	}
	for index := end - start; index < maxRows; index++ {
		result.WriteByte('\n')
	}

	result.WriteString(strings.Repeat("─", min(width, 120)))
	result.WriteByte('\n')
	if len(model.Entries) > 0 && model.Selected >= 0 && model.Selected < len(model.Entries) {
		entry := model.Entries[model.Selected]
		result.WriteString(truncateRight("source: "+entry.Source, width))
		result.WriteByte('\n')
		result.WriteString(truncateRight("target: "+entry.Destination, width))
		result.WriteByte('\n')
		if entry.Concurrency > 0 {
			result.WriteString(fmt.Sprintf(
				"adaptive concurrency: %d (durable bounds %d..%d)\n",
				entry.Concurrency,
				entry.Job.Policy.MinConcurrency,
				entry.Job.Policy.MaxConcurrency,
			))
		} else {
			result.WriteString("adaptive concurrency: n/a\n")
		}
	} else {
		result.WriteString("No persisted jobs. Start an upload or download.\n\n\n")
	}
	result.WriteString("↑/k ↓/j select   p pause   r resume/retry   c cancel   q detach\n")
	if model.Message != "" {
		result.WriteString(style(truncateRight(model.Message, width), "\x1b[33m", model.Color))
		result.WriteByte('\n')
	}
	return result.String()
}

func actionForKey(key byte, status jobs.Status) (Action, error) {
	switch key {
	case 'p':
		switch status {
		case jobs.StatusPending, jobs.StatusRunning, jobs.StatusRecovering:
			return ActionPause, nil
		default:
			return "", fmt.Errorf("cannot pause a %s job", status)
		}
	case 'r':
		switch status {
		case jobs.StatusPaused:
			return ActionResume, nil
		case jobs.StatusFailed:
			return ActionRetry, nil
		default:
			return "", fmt.Errorf("cannot resume or retry a %s job", status)
		}
	case 'c':
		if status.IsTerminal() {
			return "", fmt.Errorf("cannot cancel a %s job", status)
		}
		return ActionCancel, nil
	default:
		return "", errors.New("unsupported TUI action")
	}
}

func moveSelection(model *Model, delta int) {
	if len(model.Entries) == 0 {
		model.Selected = 0
		model.SelectedJobID = ""
		return
	}
	model.Selected += delta
	if model.Selected < 0 {
		model.Selected = len(model.Entries) - 1
	}
	if model.Selected >= len(model.Entries) {
		model.Selected = 0
	}
	model.SelectedJobID = model.Entries[model.Selected].Job.ID
}

func preserveSelection(current int, id jobs.ID, entries []Entry) int {
	if len(entries) == 0 {
		return 0
	}
	if id != "" {
		for index, entry := range entries {
			if entry.Job.ID == id {
				return index
			}
		}
	}
	if current < 0 {
		return 0
	}
	if current >= len(entries) {
		return len(entries) - 1
	}
	return current
}

func readKeys(input io.Reader, keys chan<- byte, result chan<- error) {
	var buffer [32]byte
	for {
		count, err := input.Read(buffer[:])
		for _, value := range buffer[:count] {
			keys <- value
		}
		if err != nil {
			result <- err
			return
		}
		if count == 0 {
			result <- io.ErrNoProgress
			return
		}
	}
}

func progressView(job jobs.Job, barWidth int) string {
	percentage := int64(0)
	if job.Progress.TotalBytes > 0 {
		percentage = job.Progress.TransferredBytes * 100 / job.Progress.TotalBytes
	} else if job.Status == jobs.StatusCompleted {
		percentage = 100
	}
	if percentage < 0 {
		percentage = 0
	}
	if percentage > 100 {
		percentage = 100
	}
	filled := int(percentage) * barWidth / 100
	return "[" + strings.Repeat("█", filled) +
		strings.Repeat("░", barWidth-filled) + "] " +
		fmt.Sprintf("%3d%%", percentage)
}

func styleStatus(value string, status jobs.Status, enabled bool) string {
	color := "\x1b[37m"
	switch status {
	case jobs.StatusCompleted:
		color = "\x1b[32m"
	case jobs.StatusRunning, jobs.StatusRecovering:
		color = "\x1b[36m"
	case jobs.StatusPaused:
		color = "\x1b[33m"
	case jobs.StatusFailed, jobs.StatusCancelling:
		color = "\x1b[31m"
	}
	return style(value, color, enabled)
}

func style(value string, code string, enabled bool) string {
	if !enabled {
		return value
	}
	return code + value + "\x1b[0m"
}

func truncateMiddle(value string, width int) string {
	if utf8.RuneCountInString(value) <= width {
		return value
	}
	if width < 5 {
		return truncateRight(value, width)
	}
	runes := []rune(value)
	left := (width - 1) / 2
	right := width - left - 1
	return string(runes[:left]) + "…" + string(runes[len(runes)-right:])
}

func truncateRight(value string, width int) string {
	if utf8.RuneCountInString(value) <= width {
		return value
	}
	if width < 2 {
		return ""
	}
	runes := []rune(value)
	return string(runes[:width-1]) + "…"
}
