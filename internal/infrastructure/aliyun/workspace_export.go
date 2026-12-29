package aliyun

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"regexp"
	"strings"
	"time"
)

func quoteShell(value string) string { return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'" }

func (c *Client) Export(ctx context.Context, id string, limits sessioncube.ArchiveLimits) ([]sessioncube.WorkspaceFile, error) {
	if _, err := sessioncube.EncodeWorkspace(nil, limits); err != nil {
		return nil, err
	}
	c.mu.Lock()
	sb := c.active[id]
	recovered := c.recovered[id] != ""
	c.mu.Unlock()
	if sb == nil && recovered {
		attached, err := c.Connect(ctx, id)
		if err != nil {
			return nil, err
		}
		sb, _ = attached.(*sandbox)
	}
	if sb == nil || !sb.persistent {
		return nil, sessioncube.ErrUnready
	}
	command := fmt.Sprintf("python3 -c %s /workspace %d %d %d", quoteShell(workspaceExportScript), limits.MaxBytes, limits.MaxFileBytes, limits.MaxFiles)
	result, err := sb.Run(ctx, command, 30*time.Second)
	if err != nil {
		return nil, err
	}
	if result.ExitCode != 0 || len(result.Stdout) > 2048 {
		return nil, sessioncube.ErrUnready
	}
	var meta struct {
		Path   string `json:"path"`
		SHA256 string `json:"sha256"`
	}
	if json.Unmarshal([]byte(result.Stdout), &meta) != nil || !regexp.MustCompile(`^/tmp/polyagent-archive-[a-zA-Z0-9_]+\.zip$`).MatchString(meta.Path) {
		return nil, sessioncube.ErrUnready
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = sb.Run(cleanup, "rm -- "+quoteShell(meta.Path), 5*time.Second)
	}()
	max := limits.MaxBytes + int64(limits.MaxFiles)*1024 + 1024
	data, err := sb.Read(ctx, meta.Path, int(max))
	if err != nil {
		return nil, err
	}
	return sessioncube.DecodeWorkspace(sessioncube.WorkspaceArchive{Data: data, SHA256: meta.SHA256}, limits)
}

// The manager invokes this only after task admission is fenced and foreground
// execution drained. Background jobs are unsupported; observed concurrent file
// mutation fails export. No credentials are present in this script or workspace.
const workspaceExportScript = `
import os,sys,stat,tempfile,zipfile,hashlib,json
root,total_limit,file_limit,count_limit=sys.argv[1],int(sys.argv[2]),int(sys.argv[3]),int(sys.argv[4])
assert stat.S_ISDIR(os.lstat(root).st_mode)
fd,out=tempfile.mkstemp(prefix='polyagent-archive-',suffix='.zip')
os.close(fd)
total=count=0
try:
 with zipfile.ZipFile(out,'w',compression=zipfile.ZIP_STORED) as archive:
  for current,dirs,names,dirfd in os.fwalk(root,follow_symlinks=False):
   for name in dirs:
    assert stat.S_ISDIR(os.stat(name,dir_fd=dirfd,follow_symlinks=False).st_mode),'unsafe directory'
   for name in sorted(names):
    before=os.stat(name,dir_fd=dirfd,follow_symlinks=False)
    assert stat.S_ISREG(before.st_mode),'not regular'
    assert not before.st_mode & 0o7000,'special permissions'
    count+=1
    assert count<=count_limit and before.st_size<=file_limit,'file limit'
    rel=os.path.relpath(os.path.join(current,name),root)
    assert len(rel.encode('utf-8'))<=240 and not any(ord(c)<32 or ord(c)==127 or c in '\\:' for c in rel),'unsafe path'
    source=os.open(name,os.O_RDONLY|os.O_NOFOLLOW,dir_fd=dirfd)
    with os.fdopen(source,'rb') as stream:
     opened=os.fstat(stream.fileno())
     assert opened.st_ino==before.st_ino and opened.st_dev==before.st_dev,'changed file'
     data=stream.read(file_limit+1)
     after=os.fstat(stream.fileno())
    assert len(data)==before.st_size and len(data)<=file_limit,'changed size'
    assert (before.st_mtime_ns,before.st_ctime_ns)==(after.st_mtime_ns,after.st_ctime_ns),'concurrent writer'
    total+=len(data)
    assert total<=total_limit,'workspace limit'
    info=zipfile.ZipInfo(rel)
    info.create_system=3
    info.external_attr=(stat.S_IFREG|stat.S_IMODE(before.st_mode))<<16
    archive.writestr(info,data)
 with open(out,'rb') as stream:
  digest=hashlib.file_digest(stream,'sha256').hexdigest()
 print(json.dumps({'path':out,'sha256':digest}))
except BaseException:
 os.unlink(out)
 raise
`
