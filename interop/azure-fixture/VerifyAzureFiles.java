import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Map;
import org.apache.iceberg.azure.adlsv2.ADLSFileIO;

public class VerifyAzureFiles {

  public static void main(String[] args) throws Exception {
    String host = args[0];
    try (ADLSFileIO io = new ADLSFileIO()) {
      io.initialize(
        Map.of(
          "adls.connection-string." + host,
          args[1],
          "adls.sas-token." + host,
          System.getenv("AZURE_FIXTURE_SAS")
        )
      );
      MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
      for (int i = 2; i < args.length; i += 2) {
        try (var stream = io.newInputFile(args[i]).newStream()) {
          String actual = HexFormat.of().formatHex(
            sha256.digest(stream.readAllBytes())
          );
          if (!actual.equals(args[i + 1])) {
            throw new IllegalStateException(
              "Unexpected Azure file bytes for " + args[i]
            );
          }
        }
      }
    }
  }
}
