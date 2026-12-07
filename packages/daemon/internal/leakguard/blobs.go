package leakguard

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
)

// binaryHead is how much of a file git's diff reads to tell whether it is binary
// (xdiff-interface.c's FIRST_FEW_BYTES), and so how much of a blob blobBatch.head reads first.
const binaryHead = 8000

// gitBatch is one git that answers its reader one question at a time on its standard input, each
// answer read as git writes it: cat-file --batch, read an object at a time (blobBatch). A question
// is written just before its answer is read, so git answers nothing the reader does not ask, and
// the batch ends with close, which stops git where the reader stopped early.
type gitBatch struct {
	// program is the git command the batch runs, args[0] of startGit: cat-file.
	program string
	// in is git's standard input, which each question is written to, and asks the reading end of
	// it, which this process holds until git has ended (close): a write to in then never fails for
	// a git that ended first, and the read of git's answer that follows meets git's own failure.
	in, asks *os.File
	// out is git's standard output, through pipe, whose reading end close shuts.
	out  *bufio.Reader
	pipe *io.PipeReader
	// stop ends the context git runs under, and ran answers how git ended.
	stop context.CancelFunc
	ran  chan error
	// stderr is git's standard error (Guard.gitFed), which exec's copy writes while git runs and
	// close reads only once ran has answered, when git and that copy have ended.
	stderr bytes.Buffer
}

// startGit starts git args in dir as a batch, in a goroutine of its own, its standard output
// written into the batch's pipe (child.stdout).
func (g *Guard) startGit(ctx context.Context, dir string, args ...string) (*gitBatch, error) {
	asks, in, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("git %s's standard input could not be made: %w", args[0], err)
	}
	ctx, stop := context.WithCancel(ctx)
	pipe, into := io.Pipe()
	batch := &gitBatch{program: args[0], in: in, asks: asks, out: bufio.NewReader(pipe), pipe: pipe, stop: stop, ran: make(chan error, 1)}
	go func() {
		_, err := g.gitFed(ctx, child{dir: dir, stdin: asks, stdout: into, stderr: &batch.stderr}, nil, args...)
		// A read past the last thing git wrote meets git's own failure, where it failed.
		_ = into.CloseWithError(err)
		batch.ran <- err
	}()
	return batch, nil
}

// close ends the batch and answers how it ended. Where the reader stopped at an error, failed, it
// stops git and answers failed, followed on a line by what git wrote on its standard error
// (gitSaid) where failed is this batch's own wrong answer (answerError) and git wrote any. Else,
// once git, its standard input closed, has ended and what it wrote after the last answer read is
// passed over, it answers git's own failure where git failed, as its run answered it: an exit
// quotes git's standard error (Guard.gitFed), and a stop by the context's end (stoppedError) names
// the time and the bound alone. A batch never started, nil, answers failed.
func (b *gitBatch) close(failed error) error {
	if b == nil {
		return failed
	}
	defer b.stop()
	_ = b.in.Close()
	if failed == nil {
		_, failed = io.Copy(io.Discard, b.out)
	} else {
		b.stop()
		_ = b.pipe.CloseWithError(failed)
	}
	ran := <-b.ran
	_ = b.asks.Close()
	if failed == nil {
		return ran
	}
	var own *answerError
	if said := gitSaid(b.stderr.String()); said != "" && errors.As(failed, &own) && own.batch == b {
		return fmt.Errorf("%w\ngit %s wrote on its standard error: %s", failed, b.program, said)
	}
	return failed
}

// answerError is an answer of batch's that is not what was asked of it, which close follows with
// what git wrote on its standard error: a header of no object of the type asked (blobBatch.ask) and
// an object cut short (blobBatch.cut).
type answerError struct {
	batch *gitBatch
	err   error
}

func (e *answerError) Error() string { return e.err.Error() }

// blobBatch is one git cat-file --batch (gitBatch), read an object at a time as git writes it, so
// that what is held is the object being read: one git answers a commit's hundreds of files, where a
// git apiece would be hundreds of processes, and one answers a push's commit objects and the blobs
// its refs are at (Guard.pushRecords). An object the reader does not name (ask) is never asked
// for, so git neither writes it nor, in a partial clone, fetches it; cat-file --batch flushes each
// answer before it reads the next id unless --buffer is given. An object cat-file does not answer
// whole is an error, never a file read as empty. cat-file applies no attribute.
type blobBatch struct {
	*gitBatch
	// id is the object being read, the one ask asked for, and kind its type, which an object cut
	// short is named by (cut).
	id, kind string
	// first holds the first bytes of the blob being read (head), one buffer for every blob: each
	// reader is done with one blob's head before it reads the next.
	first [binaryHead]byte
}

// ask asks for object id, of type kind, and reads its header, "<id> <kind> <size>", and answers its
// size, the bytes of content git writes next. A header of anything else, "<id> missing" for no such
// object or an object of another type, fails quoting what cat-file answered (answerError).
func (b *blobBatch) ask(id, kind string) (size int64, err error) {
	b.id, b.kind = id, kind
	if _, err := io.WriteString(b.in, id+"\n"); err != nil {
		return 0, err
	}
	header, err := b.out.ReadSlice('\n')
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, bufio.ErrBufferFull) {
		return 0, err
	}
	fields := strings.Fields(string(header))
	size = -1
	if len(fields) == 3 && fields[0] == id && fields[1] == kind {
		size, err = strconv.ParseInt(fields[2], 10, 64)
	}
	if err != nil || size < 0 {
		return 0, &answerError{b.gitBatch, fmt.Errorf("git cat-file answered %q for %s %s", strings.TrimSpace(string(header)), kind, id)}
	}
	return size, nil
}

// head asks for blob id (ask) and reads its first binaryHead bytes, or all of it where it is
// shorter, and answers how many bytes of it are left and whether those bytes hold a zero byte,
// zero, which git's own diff then decides (Guard.binaries). The bytes are the batch's own, good
// until the next head. A header of no blob fails quoting what cat-file answered (answerError).
func (b *blobBatch) head(id string) (rest int64, head []byte, zero bool, err error) {
	size, err := b.ask(id, "blob")
	if err != nil {
		return 0, nil, false, err
	}
	head = b.first[:min(size, binaryHead)]
	if _, err := io.ReadFull(b.out, head); err != nil {
		return 0, nil, false, b.cut(err)
	}
	rest = size - int64(len(head))
	return rest, head, bytes.IndexByte(head, 0) >= 0, nil
}

// object asks for object id, of type kind (ask), and answers it whole, as git holds it: a push's
// commit object, whose headers Guard.commitRecords reads. An object git does not write whole fails
// as cut short (cut).
func (b *blobBatch) object(id, kind string) ([]byte, error) {
	size, err := b.ask(id, kind)
	if err != nil {
		return nil, err
	}
	object := make([]byte, size)
	if _, err := io.ReadFull(b.out, object); err != nil {
		return nil, b.cut(err)
	}
	return object, b.end()
}

// text reads blob id as a text file of at most bound bytes and answers its content. A blob whose
// head holds a zero byte it reads only where textual, git having called it text, and else passes
// over and answers zero. A text blob above bound it leaves unread and answers its size, over, 0 for
// every other blob; the batch reads nothing after it, and the caller ends it there (close).
func (b *blobBatch) text(id string, bound int64, textual bool) (file string, zero bool, over int64, err error) {
	rest, head, zero, err := b.head(id)
	if err != nil {
		return "", false, 0, err
	}
	if zero && !textual {
		return "", true, 0, b.skip(rest)
	}
	if size := int64(len(head)) + rest; size > bound {
		return "", false, size, nil
	}
	var content strings.Builder
	content.Grow(len(head) + int(rest))
	content.Write(head)
	if _, err := io.CopyN(&content, b.out, rest); err != nil {
		return "", false, 0, b.cut(err)
	}
	return content.String(), false, 0, b.end()
}

// errEnough stops a read of a blob's lines whose reader wants no more of them (blobBatch.eachLine).
var errEnough = errors.New("no more of the blob's lines are wanted")

// eachLine reads blob id as text does, without holding it whole: it hands fn each line of it as
// git writes it (eachField), its line ending off (lineText), until fn answers false, and passes
// over the rest unread. The line is the batch's own, good until fn returns. A zero byte, a blob
// above bound and textual are answered as text answers them.
func (b *blobBatch) eachLine(id string, bound int64, textual bool, fn func(line []byte) bool) (zero bool, over int64, err error) {
	rest, head, zero, err := b.head(id)
	if err != nil {
		return false, 0, err
	}
	if zero && !textual {
		return true, 0, b.skip(rest)
	}
	if size := int64(len(head)) + rest; size > bound {
		return false, size, nil
	}
	left := &io.LimitedReader{R: b.out, N: rest}
	err = eachField(io.MultiReader(bytes.NewReader(head), left), '\n', func(line []byte) error {
		if !fn(lineText(line)) {
			return errEnough
		}
		return nil
	})
	if err != nil && !errors.Is(err, errEnough) {
		return false, 0, b.cut(err)
	}
	// What eachField read ahead of the line it stopped at is gone with it, so left holds just what
	// git has still to write of the blob; where git's output ended early, skip finds it cut short.
	return false, 0, b.skip(left.N)
}

// skip passes over the rest of the blob head read, rest bytes of it, unread.
func (b *blobBatch) skip(rest int64) error {
	if _, err := io.CopyN(io.Discard, b.out, rest); err != nil {
		return b.cut(err)
	}
	return b.end()
}

// end reads the newline git writes after each object's content, which is where its size says the
// content ends.
func (b *blobBatch) end() error {
	end, err := b.out.ReadByte()
	if err == nil && end != '\n' {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return b.cut(err)
	}
	return nil
}

// cut is the error of an object whose content git did not write whole: git's own failure where git
// failed, and else the object cut short, named by its type and id (answerError).
func (b *blobBatch) cut(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return &answerError{b.gitBatch, fmt.Errorf("git cat-file answered %s %s cut short", b.kind, b.id)}
	}
	return err
}
