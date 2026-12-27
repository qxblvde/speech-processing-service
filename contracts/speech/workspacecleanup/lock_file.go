package workspacecleanup

import (
	"errors"
	"io/fs"
	"os"
	"syscall"
)

// Services use different UIDs in a shared sticky directory. Linux
// fs.protected_regular rejects O_CREAT for an existing file owned by another
// service even when it is readable. Open existing inodes without O_CREAT and
// use exclusive creation only when absent. Never unlink or chmod a live lock.
func openLockFile(root *os.Root, name string) (*os.File, error) {
	flags := os.O_RDONLY | syscall.O_NONBLOCK
	f, err := root.OpenFile(name, flags, 0)
	if errors.Is(err, fs.ErrNotExist) {
		f, err = root.OpenFile(name, flags|os.O_CREATE|os.O_EXCL, 0644)
		if errors.Is(err, fs.ErrExist) {
			// Another service won creation; join its inode without O_CREAT.
			f, err = root.OpenFile(name, flags, 0)
		}
	}
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	// os.Root may resolve in-root symlinks itself. Check the directory entry as
	// well as the descriptor so a symlink/non-regular entry is never a lock.
	entry, err := root.Lstat(name)
	if err != nil {
		f.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() || !entry.Mode().IsRegular() || !os.SameFile(info, entry) {
		f.Close()
		return nil, errors.New("coordination lock must be a regular file")
	}
	return f, nil
}
