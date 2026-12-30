package workspaceupload

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"github.com/google/uuid"
)

func ManagerImporter(controller *sessioncube.Controller, provider sessioncube.ManagedProvider, archives sessioncube.ArchiveReader, template string) ImportFunc {
	return func(ctx context.Context, owner, session, batch string, files []File, fetch func(File) ([]byte, error)) error {
		ctx, cancelImport := context.WithTimeout(ctx, 40*time.Second)
		defer cancelImport()
		task := uuid.NewString()
		doc, err := controller.Begin(ctx, session, owner, task, time.Now().UTC())
		if err != nil {
			if errors.Is(err, sessioncube.ErrConflict) || errors.Is(err, sessioncube.ErrUnready) {
				return ErrConflict
			}
			return err
		}
		token := doc.State.Task.Token
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
			defer cancel()
			_, _ = controller.End(cleanup, session, owner, task, token, time.Now().UTC())
		}()
		return controller.Execute(ctx, session, owner, task, token, provider, archives, template, time.Now().UTC(), func(sb sessioncube.Sandbox) error {
			return publish(ctx, sb, batch, files, fetch)
		})
	}
}

func quoted(value string) string { return "'" + strings.ReplaceAll(value, "'", "'\x22'\x22'") + "'" }

func runPython(ctx context.Context, sb sessioncube.Sandbox, script string, args ...string) (sessioncube.CommandResult, error) {
	command := "python3 -c " + quoted(script)
	for _, arg := range args {
		command += " " + quoted(arg)
	}
	result, err := sb.Run(ctx, command, 12*time.Second)
	if err != nil {
		return result, ErrUnavailable
	}
	return result, nil
}

func publish(ctx context.Context, sb sessioncube.Sandbox, batch string, files []File, fetch func(File) ([]byte, error)) error {
	if !safeID(batch) || !validateFiles(files) {
		return ErrUnavailable
	}
	manifest, err := json.Marshal(files)
	if err != nil {
		return err
	}
	stage := ".incoming-" + uuid.NewString()
	manifestArg := base64.StdEncoding.EncodeToString(manifest)
	setup, err := runPython(ctx, sb, prepareImport, batch, stage, manifestArg, strconv.Itoa(maxBatch))
	if err != nil {
		return err
	}
	if setup.ExitCode == 3 {
		return nil
	} // Published in a previous attempt and verified.
	if setup.ExitCode != 0 {
		return ErrUnavailable
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 6*time.Second)
		defer cancel()
		_, _ = runPython(cleanup, sb, removeImport, stage)
	}()
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, err := fetch(file)
		if err != nil {
			return err
		}
		if err := sb.Write(ctx, "/workspace/uploads/"+stage+"/"+file.Path, data); err != nil {
			return ErrUnavailable
		}
	}
	result, err := runPython(ctx, sb, publishImport, batch, stage, manifestArg)
	if err != nil || result.ExitCode != 0 {
		return ErrUnavailable
	}
	return nil
}

// The generated staging directory and fixed workspace roots are the only
// targets. Caller paths are consumed as manifest data, never shell tokens.
const verifyImport = `
import base64, hashlib, json, os, stat, sys
from pathlib import Path
root=Path('/workspace')
parent=root/'uploads'
batch, stage, encoded=sys.argv[1:4]
files=json.loads(base64.b64decode(encoded))
def directory(p):
    return stat.S_ISDIR(p.lstat().st_mode)
def verify(where):
    if not directory(where):
        return False
    for obj in files:
        current=where
        parts=obj['path'].split('/')
        for piece in parts[:-1]:
            current=current/piece
            if not directory(current):
                return False
        f=current/parts[-1]
        st=f.lstat()
        if not stat.S_ISREG(st.st_mode) or st.st_size != obj['size']:
            return False
        with f.open('rb') as data:
            if hashlib.sha256(data.read()).hexdigest() != obj['digest']:
                return False
    return True
root.mkdir(exist_ok=True)
if not directory(root):
    sys.exit(1)
`

const prepareImport = verifyImport + `
parent.mkdir(exist_ok=True)
if not directory(parent):
    sys.exit(1)
target=parent/batch
if os.path.lexists(target):
    sys.exit(3 if verify(target) else 1)
total=sum(obj['size'] for obj in files)
count=len(files)
for current, _, names in os.walk(root, followlinks=False):
    for name in names:
        st=(Path(current)/name).lstat()
        if stat.S_ISREG(st.st_mode):
            total+=st.st_size
            count+=1
        if total>int(sys.argv[4]) or count>10000:
            sys.exit(1)
temp=parent/stage
temp.mkdir(mode=0o700)
for item in files:
    (temp/item['path']).parent.mkdir(parents=True, exist_ok=True)
`

const publishImport = verifyImport + `
import ctypes
temp=parent/stage
if not directory(parent) or not verify(temp):
    sys.exit(1)
# Linux renameat2 with RENAME_NOREPLACE publishes atomically.
lib=ctypes.CDLL(None,use_errno=True)
os.chmod(temp,0o755)
fd=os.open(parent,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
try:
    if lib.renameat2(fd,stage.encode(),fd,batch.encode(),1)!=0:
        sys.exit(1)
finally:
    os.close(fd)
`

const removeImport = `
import os, shutil, stat, sys
from pathlib import Path
root=Path('/workspace')
parent=root/'uploads'
temp=parent/sys.argv[1]
if stat.S_ISDIR(root.lstat().st_mode) and stat.S_ISDIR(parent.lstat().st_mode) and os.path.lexists(temp):
    if stat.S_ISDIR(temp.lstat().st_mode):
        shutil.rmtree(temp)
`
