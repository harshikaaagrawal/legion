package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/sjawhar/envoy/fileerr"

	"github.com/sjawhar/legion/daemon/internal/claim"
)

// DeploymentInstructionsFile is the copy of the operator's instructions every pane's prompt reads,
// under the state directory.
const DeploymentInstructionsFile = "deployment-instructions.md"

// PlanGuidanceFile is the copy of the operator's plan guidance an owner's prompt reads, under the
// state directory.
const PlanGuidanceFile = "plan-guidance.md"

// DeploymentInstructionsCopy is the copy of the operator's instructions under stateDir: the one
// path WriteDeploymentInstructions writes and every launch's prompt reads.
func DeploymentInstructionsCopy(stateDir string) string {
	return filepath.Join(stateDir, DeploymentInstructionsFile)
}

// PlanGuidanceCopy is the copy of the operator's plan guidance under stateDir: the one path
// WritePlanGuidance writes and every owner's launch reads.
func PlanGuidanceCopy(stateDir string) string {
	return filepath.Join(stateDir, PlanGuidanceFile)
}

// ExperimentsDir is the directory under the state directory holding the copies of every declared
// variant's instructions, a directory per experiment: a launch's prompt reads the copy of each
// arm its unit was drawn into. It is a directory per experiment rather than one flat
// `<experiment>-<variant>.md` because no name may hold `/` while both may hold `-`
// (config.experimentNamePattern), so a flat name would let two pairs collide.
const ExperimentsDir = "experiments"

// MemoryInstructionsFile is the copy of the `memory` block's instructions every role of a
// memory-group tree's prompt reads, under the state directory: the name it has had since before
// any experiment was declared, which the block's arm keeps (Variant.MemoryBlock).
const MemoryInstructionsFile = "memory-instructions.md"

// VariantInstructionsFile is the copy of one declared variant's instructions file under the state
// directory: `<stateDir>/memory-instructions.md` for the arm the `memory` block declares
// (Variant.MemoryBlock), and `<stateDir>/experiments/<experiment>/<variant>.md` for an arm of the
// `experiments` key.
func VariantInstructionsFile(stateDir, experiment string, variant Variant) string {
	if variant.MemoryBlock {
		return filepath.Join(stateDir, MemoryInstructionsFile)
	}
	return filepath.Join(stateDir, ExperimentsDir, experiment, variant.Name+".md")
}

// ReadSecretPointer is the trimmed contents of the file a pointer key names — `variable` is the
// key as the operator wrote it (`envoy_token_file`, `operator_token_file`), so the refusal reads
// in their words. A set pointer is authoritative: a missing, unreadable, or blank file is a
// refusal naming the key, never a fallback to another source. A file that could not be read is
// named by the key and why alone (unreadable), and a blank one by its path too. The contents never
// appear in an error.
func ReadSecretPointer(variable, file string) (string, error) {
	contents, err := os.ReadFile(file)
	if err != nil {
		return "", unreadable(variable, err)
	}
	secret := strings.TrimSpace(string(contents))
	if secret == "" {
		return "", fmt.Errorf("%s names %s, which is empty", variable, file)
	}
	return secret, nil
}

// unreadable is a secret's file that could not be read, refused naming variable, the key or
// variable that names it, and why in fileerr's words (`it does not exist`), never the path or err's
// own text, which repeats it: a pointer is where a person who pasted the secret itself puts it, an
// nkey seed or a token, and such a refusal printed it whole, twice. It unwraps to err, so
// errors.Is(err, fs.ErrNotExist) still holds. fileerr is the daemon's one reading of such an
// error.
func unreadable(variable string, err error) error {
	return fmt.Errorf("%s names a file that could not be read: %w", variable, fileerr.Err(err))
}

// ReadPrivateSecretPointer is ReadSecretPointer for a secret a group- or other-readable copy of
// would be a second way in — the operator bearer, which buys a controller capability and opens every
// operator route, and the NATS nkey seed file `legion controller start` hands its Oh My Pi —
// `variable` is the key or flag as the operator wrote it (`operator_token_file`,
// `--operator-token-file`, `nats_nkey_seed_file`). The file is opened once, and the open descriptor
// must be a regular file whose mode grants its group and others nothing before its trimmed,
// non-empty contents are read from that same descriptor, so nothing swapped in between a check and
// a read is ever read. The open does not block, so a FIFO is refused rather than waited on. The
// contents never appear in an error.
func ReadPrivateSecretPointer(variable, file string) (string, error) {
	return readSecretFile(variable, file, func(os.FileInfo) secretMode { return ownerOnly })
}

// ReadGroupSecretPointer is ReadPrivateSecretPointer for the NATS nkey seed the daemon reads, whose
// group may read it when root owns it and the reader is not root: a daemon running as a non-root
// uid in a pod reads a kubelet-mounted Secret file, always root's, only through the pod's fsGroup.
// Such a file is refused only when its group can write it or others can touch it at all. Any other
// file — the reader's own seed on a shared host, or another user's — is held to
// ReadPrivateSecretPointer's 0600. The owner and mode come from the descriptor the contents are
// read from, so the file judged is the file read.
func ReadGroupSecretPointer(variable, file string) (string, error) {
	return readSecretFile(variable, file, func(info os.FileInfo) secretMode {
		if stat, ok := info.Sys().(*syscall.Stat_t); ok && stat.Uid == mountOwner && readerUID() != int(mountOwner) {
			return groupMount
		}
		return ownerOnly
	})
}

// readerUID is the uid reading the file: when it is root, a root-owned file is its own, held to
// 0600. Tests replace it.
var readerUID = os.Geteuid

// mountOwner is the uid a kubelet's Secret files belong to, root; tests replace it.
var mountOwner uint32 = 0

// secretMode is the mode a secret file must keep: forbidden holds the permission bits refused, and
// says and fix word the refusal.
type secretMode struct {
	forbidden os.FileMode
	says, fix string
}

var (
	ownerOnly  = secretMode{0o077, "is readable by its group or others", "chmod 0600 it"}
	groupMount = secretMode{0o027, "is writable by its group or open to others", "chmod g-w,o-rwx it, or mount it with defaultMode: 0440"}
)

// readSecretFile is ReadPrivateSecretPointer's open, check, and read, refusing the bits of the mode
// modeFor answers for the open file. A file that could not be opened, examined or read is named by
// variable and why alone (unreadable); one that was opened is named by its path too.
func readSecretFile(variable, file string, modeFor func(os.FileInfo) secretMode) (string, error) {
	f, err := os.OpenFile(file, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", unreadable(variable, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", unreadable(variable, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%s names %s, which is not a regular file", variable, file)
	}
	if m, mode := modeFor(info), info.Mode().Perm(); mode&m.forbidden != 0 {
		return "", fmt.Errorf("%s %s %s (mode %#o); %s", variable, file, m.says, mode, m.fix)
	}
	contents, err := io.ReadAll(f)
	if err != nil {
		return "", unreadable(variable, err)
	}
	token := strings.TrimSpace(string(contents))
	if token == "" {
		return "", fmt.Errorf("%s names %s, which is empty", variable, file)
	}
	return token, nil
}

// ReadInstructions is the operator's instructions file the daemon's configuration names
// (InstructionsPath), read as readDeploymentInstructions reads it: boot reads it, and the daemon
// again before every launch.
func (c Config) ReadInstructions() ([]byte, error) {
	return readDeploymentInstructions(c.InstructionsPath, c.instructionsUnshaped)
}

// ReadInstructions is the operator's instructions file the controller's configuration names
// (InstructionsPath), read as readDeploymentInstructions reads it. It writes nothing, so
// `legion controller start` runs it before the one daemon call it makes.
func (c ControllerConfig) ReadInstructions() ([]byte, error) {
	return readDeploymentInstructions(c.InstructionsPath, c.instructionsUnshaped)
}

// readDeploymentInstructions is the operator's instructions file at path, refused when it is
// missing, unreadable, or blank: a configured file with nothing in it is a misconfiguration, not
// an empty fragment. The refusal names the path, and the read's error, which repeats it, where the
// file writes `instructions` in a path's shape (pathShape); where it does not (unshaped), it names
// the key and why in fileerr's words (unreadable), never the path, since the loader takes any word
// there, a token pasted where the path goes among them. It writes nothing.
func readDeploymentInstructions(path string, unshaped bool) ([]byte, error) {
	contents, err := os.ReadFile(path)
	switch {
	case err != nil && unshaped:
		return nil, unreadable("instructions", err)
	case err != nil:
		return nil, fmt.Errorf("instructions file %s could not be read: %w", path, err)
	case strings.TrimSpace(string(contents)) != "":
		return contents, nil
	case unshaped:
		return nil, errors.New("instructions names a file that is empty")
	}
	return nil, fmt.Errorf("instructions file %s is empty", path)
}

// MaterializeInstructions reads the operator's instructions file the controller's configuration
// names (ReadInstructions) and writes `# Deployment instructions (<legionID>)`, a blank line, and
// its contents verbatim to `<stateDir>/deployment-instructions.md`, returning that path — the
// file every launch's composed system prompt ends with (runtime.ComposePrompt), so a role is never
// handed the operator's own path, which a pod cannot read. legionID is the configuration's
// project.
//
// A file ReadInstructions refuses writes nothing.
func (c ControllerConfig) MaterializeInstructions(stateDir string) (string, error) {
	contents, err := c.ReadInstructions()
	if err != nil {
		return "", err
	}
	if err := WriteDeploymentInstructions(contents, stateDir, c.Project); err != nil {
		return "", err
	}
	return DeploymentInstructionsCopy(stateDir), nil
}

// WriteDeploymentInstructions is MaterializeInstructions' write, of contents ReadInstructions
// answered, to DeploymentInstructionsCopy: boot reads the file with every other refusal before it
// writes anything, and writes this copy before the first pane opens; the daemon writes it again
// whenever a launch reads an edited file. The copy is replaced whole, so a launch composing its
// prompt while it is written reads the old copy or the new one, never half of one. A failure names
// the path only where it has a path's shape (writeFailure), since the state directory is a path the
// operator writes.
func WriteDeploymentInstructions(contents []byte, stateDir, legionID string) error {
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return writeFailure("create state directory", stateDir, "create the state directory", err)
	}
	target := DeploymentInstructionsCopy(stateDir)
	body := fmt.Sprintf("# Deployment instructions (%s)\n\n%s", legionID, contents)
	if err := writeAtomically(target, body); err != nil {
		return writeFailure("write", target, "write the deployment instructions' copy in the state directory", err)
	}
	return nil
}

// writeFailure is a failed write under the state directory: `<what> <path>: <cause>` where the
// path has a path's shape (pathShape), what being `create state directory` or `write`, and
// otherwise unshaped, which says what failed without its path, and the cause. The cause is err's
// alone (osCause) in both, since an os error's own text repeats a path: the path, or the
// temporary file writeAtomically renames onto it, `.<base>.<N>`, whose N is random digits that
// can hold a token's run. The path holds the state directory, a path the operator writes, and a
// variant's copy's path its experiment's and its own name.
func writeFailure(what, path, unshaped string, err error) error {
	if pathShape(path) {
		return fmt.Errorf("%s %s: %w", what, path, osCause(err))
	}
	return fmt.Errorf("%s: %w", unshaped, osCause(err))
}

// osCause is err's cause where err is an os error that repeats its path (*fs.PathError,
// *os.LinkError), and err otherwise.
func osCause(err error) error {
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		return pathErr.Err
	}
	var linkErr *os.LinkError
	if errors.As(err, &linkErr) {
		return linkErr.Err
	}
	return err
}

// PlanGuidanceMaxBytes is the most a plan guidance file may hold. Every owner reads the whole
// guidance at every launch, after Legion's own parts of the owner's prompt, which are about 90 KB
// today; under Kubernetes the composed prompt travels in one launcher start frame of at most
// shimwire.MaxFrameBytes (1 MiB) with the deployment's instructions and each arm's, and an owner
// prompt past it is refused at every owner launch. 64 KiB keeps the guidance a small part of both,
// about 16,000 tokens of standing text, which is far more than a guidance of a few points needs.
const PlanGuidanceMaxBytes = 64 << 10

// ReadPlanGuidance is the operator's plan guidance file the daemon's configuration names
// (PlanGuidancePath), read as readPlanGuidance reads it: boot reads it, `legion config check`
// with it, and the daemon again before every launch.
func (c Config) ReadPlanGuidance() ([]byte, error) {
	return readPlanGuidance(c.PlanGuidancePath, c.planGuidanceUnshaped)
}

// readPlanGuidance is the operator's plan guidance file at path (`plan_guidance`), refused when it
// is missing, unreadable, or blank: a configured file with nothing in it is a misconfiguration, not
// an empty guidance. A path that is not a regular file (a directory, a FIFO, a device such as
// /dev/zero) and a file over PlanGuidanceMaxBytes are refused naming the key, so boot never reads
// forever and no owner launch is refused for a prompt the guidance made too long. Each refusal
// names the path, and a read's error, which repeats it, where the file writes `plan_guidance` in a
// path's shape (pathShape); where it does not (unshaped), it names the key alone, with why in
// fileerr's words for a file that could not be read (unreadable), never the path, since the loader
// takes any word there, a token pasted where the path goes among them, as it does for
// `instructions` (readDeploymentInstructions). It writes nothing, so boot reads it with every other
// refusal before it writes anything, and `legion config check` refuses what boot refuses.
func readPlanGuidance(path string, unshaped bool) ([]byte, error) {
	cannotRead := func(err error) error {
		if unshaped {
			return unreadable("plan_guidance", err)
		}
		return fmt.Errorf("plan guidance file %s could not be read: %w", path, err)
	}
	// O_NONBLOCK so that the open of a FIFO with no writer returns, and the Stat below refuses it.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, cannotRead(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, cannotRead(err)
	}
	if !info.Mode().IsRegular() {
		if unshaped {
			return nil, errors.New("plan_guidance names a path that is not a regular file")
		}
		return nil, fmt.Errorf("plan_guidance names %s, which is not a regular file", path)
	}
	contents, err := io.ReadAll(io.LimitReader(f, PlanGuidanceMaxBytes+1))
	if err != nil {
		return nil, cannotRead(err)
	}
	if len(contents) > PlanGuidanceMaxBytes {
		if unshaped {
			return nil, fmt.Errorf("plan_guidance names a file that holds more than %d bytes, the most an owner's prompt takes of it", PlanGuidanceMaxBytes)
		}
		return nil, fmt.Errorf("plan_guidance names %s, which holds more than %d bytes, the most an owner's prompt takes of it", path, PlanGuidanceMaxBytes)
	}
	switch {
	case strings.TrimSpace(string(contents)) != "":
		return contents, nil
	case unshaped:
		return nil, errors.New("plan_guidance names a file that is empty")
	}
	return nil, fmt.Errorf("plan guidance file %s is empty", path)
}

// WritePlanGuidance writes `# Plan guidance of this deployment (<legionID>)`, a blank line,
// Legion's sentence that the guidance binds no plan, a blank line, and contents, which
// ReadPlanGuidance answered, verbatim to PlanGuidanceCopy. Boot writes it before the first pane
// opens, so no launch reads the operator's own path, and the daemon writes it again whenever a
// launch reads an edited file, as it does the instructions' copies (instructionsCopies in
// internal/daemon). The copy is replaced whole, so an owner's launch composing its prompt while it
// is written reads the old copy or the new one, never half of one. The path is no answer of its
// own: a reader of the copy builds it with PlanGuidanceCopy. Under Kubernetes the copy is on the
// daemon's own disk, which no pod reaches, and the composed prompt goes to the pod in its start
// command. Under tmux every pane runs as the daemon's Unix user, so a pane can rewrite the copy,
// and the next owner launch reads what it wrote until the daemon next reads an edit of the
// operator's file, as with the deployment instructions' copy. A failure names the path only where
// it has a path's shape (writeFailure), since the state directory is a path the operator writes.
func WritePlanGuidance(contents []byte, stateDir, legionID string) error {
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return writeFailure("create state directory", stateDir, "create the state directory", err)
	}
	target := PlanGuidanceCopy(stateDir)
	body := fmt.Sprintf("# Plan guidance of this deployment (%s)\n\nLegion requires none of this guidance and refuses no plan for a step it lacks.\n\n%s", legionID, contents)
	if err := writeAtomically(target, body); err != nil {
		return writeFailure("write", target, "write the plan guidance's copy in the state directory", err)
	}
	return nil
}

// ReadMemoryInstructions is the project's memory instructions file
// (`projects.<KEY>.memory.instructions`, the memory arm of the experiment the block is), refused
// naming the operator's path when it is missing, unreadable, or blank: a configured file with
// nothing in it is a misconfiguration, not an empty fragment. The path is named only where it has
// a path's shape (pathShape), and the read's error, which repeats it, with it; otherwise the
// refusal names the key and why in fileerr's words (unreadable), since the reader holds the path
// to a clean absolute one alone, which a token pasted after a "/" is. It writes nothing, so boot
// reads it with every other refusal before it writes anything. It refuses in the block's own words
// rather than ReadVariantInstructions', since the documentation quotes them and the block is
// refused in no new way; an arm of `experiments.memory`, which is the `experiments` key's, is read
// by ReadVariantInstructions as every arm of that key is.
func ReadMemoryInstructions(instructionsPath string) ([]byte, error) {
	contents, err := os.ReadFile(instructionsPath)
	shaped := pathShape(instructionsPath)
	switch {
	case err != nil && !shaped:
		return nil, unreadable("memory instructions", err)
	case err != nil:
		return nil, fmt.Errorf("memory instructions file %s could not be read: %w", instructionsPath, err)
	case strings.TrimSpace(string(contents)) != "":
		return contents, nil
	case !shaped:
		return nil, errors.New("memory instructions names a file that is empty")
	}
	return nil, fmt.Errorf("memory instructions file %s is empty", instructionsPath)
}

// tokenNameShown stands, in what ReadVariantInstructions and WriteVariantInstructions print, for
// an experiment's or a variant's name that holds a token's run (tokenShaped), which
// experimentNamePattern takes: those are handed the two names alone, not always their places.
const tokenNameShown = "[a name that holds a token's run]"

// variantNamed is the variant variant of the experiment experiment as a refusal names them by
// their names alone: each name where it holds no token's run, and tokenNameShown in its place
// where it holds one.
func variantNamed(experiment, variant string) string {
	shown := func(name string) string {
		if tokenShaped(name) {
			return tokenNameShown
		}
		return name
	}
	return "experiment " + shown(experiment) + " variant " + shown(variant)
}

// ReadVariantInstructions is one declared variant's instructions file
// (`projects.<KEY>.experiments.<name>.variants[].instructions`), refused naming the operator's
// path, with the experiment and the arm that name it, when it is missing, unreadable, or blank: a
// configured key with nothing to append is a misconfiguration, not an empty fragment. The path is
// named, and the read's error with it, only where it has a path's shape, as
// ReadMemoryInstructions names one, and each name only where it holds no token's run, with
// tokenNameShown in its place otherwise. It writes nothing, so boot reads every variant's file with
// every other refusal before it writes anything. The `memory` block's own `instructions` is read by
// ReadMemoryInstructions instead.
func ReadVariantInstructions(experiment, variant, instructionsPath string) ([]byte, error) {
	contents, err := os.ReadFile(instructionsPath)
	of, shaped := "of "+variantNamed(experiment, variant), pathShape(instructionsPath)
	switch {
	case err != nil && !shaped:
		return nil, unreadable("instructions "+of, err)
	case err != nil:
		return nil, fmt.Errorf("instructions file %s %s could not be read: %w", instructionsPath, of, err)
	case strings.TrimSpace(string(contents)) != "":
		return contents, nil
	case !shaped:
		return nil, fmt.Errorf("instructions %s names a file that is empty", of)
	}
	return nil, fmt.Errorf("instructions file %s %s is empty", instructionsPath, of)
}

// ReadHookPrompt is the words of the prompt_file of hook, the hook at index of `hooks`
// (Hook.PromptFile), refused naming the hook and the operator's path when the file is missing,
// unreadable, or blank: a configured file with nothing in it is a misconfiguration, not an empty
// prompt, which is this loader's rule for every path key. The hook is named by its name where it
// has a name's shape (nameShape) and by its place (`hooks[0]`) otherwise; the path, and the read's
// error, which repeats it, are named where the file writes prompt_file in a path's shape
// (pathShape), and otherwise the refusal says why in fileerr's words (unreadable), never the path:
// the loader takes any word in either key, a token pasted there among them. It writes nothing, so
// boot reads it with every other refusal before it writes anything. The words come back without
// the whitespace around them, since a file's last newline is no part of what the hook says.
func ReadHookPrompt(index int, hook Hook) (string, error) {
	key := "hook " + hook.Name + " prompt_file"
	if !nameShape(hook.Name) {
		key = fmt.Sprintf("%s[%d].prompt_file", hooksKey, index)
	}
	words, err := readPromptFile(key, hook.PromptFile, hook.promptUnshaped, os.ReadFile)
	return string(words), err
}

// ReadRolePrompt is the words of the prompt_file of role, a role of `roles` (Role.PromptFile),
// read and refused as ReadHookPrompt reads and refuses a hook's, under the key
// `roles.<name>.prompt_file`: the role's name has passed the role grammar, so the key names it.
// Boot reads it beside the hooks' (internal/daemon's readBoot), and so `legion config check` and
// `legion probe-boot` do too.
func ReadRolePrompt(role Role) ([]byte, error) {
	return readPromptFile(definedRolePromptField(role.Name), role.PromptFile, role.promptUnshaped, os.ReadFile)
}

func definedRolePromptField(role claim.Role) string {
	return rolesKey + "." + string(role) + ".prompt_file"
}

// readPromptFile is the words of the prompt file at path, which key names, refused naming key and
// path when the file is missing, unreadable, or blank; where unshaped (the file writes the path in
// no path's shape, pathShape), the refusal names key and why in fileerr's words (unreadable), never
// the path. It is the one reader of hook and role prompt files.
func readPromptFile(key, path string, unshaped bool, read func(string) ([]byte, error)) ([]byte, error) {
	contents, err := read(path)
	switch {
	case err == errPromptNotRegular && unshaped:
		return nil, fmt.Errorf("%s names a file that could not be read: %w", key, err)
	case err != nil && unshaped:
		return nil, unreadable(key, err)
	case err != nil:
		return nil, fmt.Errorf("%s %s could not be read: %w", key, path, err)
	}
	words := bytes.TrimSpace(contents)
	switch {
	case len(words) != 0:
		return words, nil
	case unshaped:
		return nil, fmt.Errorf("%s names a file that is empty", key)
	}
	return nil, fmt.Errorf("%s %s is empty", key, path)
}

var errPromptNotRegular = errors.New("not a regular file")

// readRegularPromptFile follows symlinks but does not wait for a writer on a named pipe.
// Check and read the same descriptor so the source cannot change type between those operations.
func readRegularPromptFile(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errPromptNotRegular
	}
	return io.ReadAll(f)
}

// WriteVariantInstructions writes the copy of contents ReadVariantInstructions answered (or, for
// the `memory` block's arm, ReadMemoryInstructions), one per variant that names a file, at
// VariantInstructionsFile: boot reads every such file with every other refusal before it writes
// anything, and writes these copies before the first pane opens; the daemon writes one again
// whenever a launch reads an edited file. Each copy is replaced whole, so a launch composing its
// prompt while it is written reads the old copy or the new one, never half of one. The reads and
// the write are separate, where the deployment's own has a Materialize pair as well, because only
// the daemon writes a variant's copy and boot refuses before it writes. The path is no answer of
// its own: a reader of the copy builds it with VariantInstructionsFile, as a launch's arms do
// (experiment.Launch). The copy is headed `# Memory instructions (<legionID>)` for the block's
// arm, as the block's copy was before any experiment was declared, and
// `# <experiment>/<variant> instructions (<legionID>)` for an arm of the `experiments` key. A
// failure names the path only where it has a path's shape, and the variant by its place
// (variantCopyNamed) otherwise (writeFailure).
func WriteVariantInstructions(contents []byte, stateDir, legionID, experiment string, variant Variant) error {
	target := VariantInstructionsFile(stateDir, experiment, variant)
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		return writeFailure("create state directory", filepath.Dir(target), "create the state directory of the instructions' copy of "+variantCopyNamed(experiment, variant), err)
	}
	header := fmt.Sprintf("# %s/%s instructions (%s)", experiment, variant.Name, legionID)
	if variant.MemoryBlock {
		header = fmt.Sprintf("# Memory instructions (%s)", legionID)
	}
	if err := writeAtomically(target, header+"\n\n"+string(contents)); err != nil {
		return writeFailure("write", target, "write the instructions' copy of "+variantCopyNamed(experiment, variant), err)
	}
	return nil
}

// variantCopyNamed is the variant of experiment whose copy WriteVariantInstructions writes, as a
// refusal names it without its path: the memory block for the block's arm; the variant's path in
// the file, which names a name that holds a token's run by its place, for an arm of the declared
// list (Variant.ConfigFilesField, less `.config_files`); and otherwise its names (variantNamed).
func variantCopyNamed(experiment string, variant Variant) string {
	if variant.MemoryBlock {
		return "the memory block"
	}
	if field, ok := strings.CutSuffix(variant.ConfigFilesField, ".config_files"); ok {
		return field
	}
	return variantNamed(experiment, variant.Name)
}

// rolePromptsDir holds the daemon's copy of each role prompt file, one `<name>.md` per role.
const rolePromptsDir = "role-prompts"

// RolePromptCopy is the daemon's copy of the prompt file of a built-in step role or a role the
// deployment defines. The two cannot collide: `roles` reserves every built-in name, and role
// names cannot hold `/`. WriteRolePrompt writes this copy, and the role's launch reads it.
func RolePromptCopy(stateDir string, name claim.Role) string {
	return filepath.Join(stateDir, rolePromptsDir, string(name)+".md")
}

// WriteRolePrompt writes the words read from a role's prompt file at RolePromptCopy, with a
// blank line before them and a newline after. The blank line starts a new paragraph after
// mechanics/headless.md when a launch joins the parts byte for byte (runtime.ComposePrompt).
// Boot writes the copy before the first pane opens, and the daemon writes it again whenever a
// launch reads an edited file. The copy is replaced whole (writeAtomically), so a launch composing
// its prompt while it is written reads the old copy or the new one, never half of one. A failure
// names the role and the os error's cause alone (osCause), as writeFailure's does: an os
// error repeats its path, and the temporary file writeAtomically renames onto the copy has
// a new name at each try, whose random digits can hold a token's run (writeFailure's
// reason).
func WriteRolePrompt(words []byte, stateDir string, name claim.Role) error {
	target := RolePromptCopy(stateDir, name)
	err := os.MkdirAll(filepath.Dir(target), 0o700)
	if err == nil {
		err = writeAtomically(target, "\n"+string(words)+"\n")
	}
	if err != nil {
		return fmt.Errorf("write the prompt's copy of role %s: %w", name, osCause(err))
	}
	return nil
}
