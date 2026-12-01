import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.DelegateToFileSystem;

/** AbstractFileSystem para FileContext (lo usa Delta) apoyado en NoWinutilsFS. */
public class NoWinutilsAFS extends DelegateToFileSystem {
  public NoWinutilsAFS(URI uri, Configuration conf) throws IOException, URISyntaxException {
    super(uri, new NoWinutilsFS(), conf, "file", false);
  }
}
