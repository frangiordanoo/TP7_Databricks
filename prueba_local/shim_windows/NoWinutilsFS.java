import java.io.File;
import java.io.IOException;
import java.net.URI;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

/** Solo para pruebas locales en Windows: evita winutils.exe (permisos POSIX simulados). */
public class NoWinutilsFS extends RawLocalFileSystem {
  private static final FsPermission PERM = new FsPermission((short) 0777);

  private FileStatus status(Path p) throws IOException {
    File f = pathToFile(p);
    if (!f.exists()) throw new java.io.FileNotFoundException("File " + p + " does not exist");
    return new FileStatus(f.length(), f.isDirectory(), 1, 32L * 1024 * 1024,
        f.lastModified(), f.lastModified(), PERM, "user", "group", makeQualified(p));
  }
  @Override public FileStatus getFileStatus(Path p) throws IOException { return status(p); }
  @Override public FileStatus[] listStatus(Path p) throws IOException {
    File f = pathToFile(p);
    if (!f.exists()) throw new java.io.FileNotFoundException("File " + p + " does not exist");
    if (f.isFile()) return new FileStatus[] { status(p) };
    String[] names = f.list();
    FileStatus[] out = new FileStatus[names.length];
    for (int i = 0; i < names.length; i++) out[i] = status(new Path(p, names[i]));
    return out;
  }
  @Override public void setPermission(Path p, FsPermission perm) { }
  @Override public void setOwner(Path p, String u, String g) { }
}
