package com.rnfs;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.security.MessageDigest;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Durable, best-effort metadata and atomic file handling for downloads.
 *
 * A cache record is only a hint. The destination file and its size/checksum
 * are always validated before a record is trusted.
 */
public final class DownloadCache {
  static final String METADATA_SUFFIX = ".rnfs-cache";
  private static final String PENDING_SUFFIX = ".rnfs-cache.pending";
  private static final String METADATA_VERSION = "2";
  private static final String BACKUP_SUFFIX = ".rnfs-backup";
  private static final String PART_PREFIX = ".rnfs-download-";
  private static final String PART_SUFFIX = ".part";
  private static final String[] LEGACY_METADATA_SUFFIXES = new String[] {
      ".rnfs-cache.json",
      ".download.json",
      ".rnfs-meta",
      ".download-meta",
      ".cache-meta"
  };

  private DownloadCache() {
  }

  public static final class Entry {
    public final String url;
    public final String headersFingerprint;
    public final long size;
    public final String sha256;
    public final int statusCode;
    public final long updatedAt;

    Entry(String url, String headersFingerprint, long size, String sha256,
          int statusCode, long updatedAt) {
      this.url = url;
      this.headersFingerprint = headersFingerprint;
      this.size = size;
      this.sha256 = sha256;
      this.statusCode = statusCode;
      this.updatedAt = updatedAt;
    }
  }

  /**
   * Returns a validated entry, or null when the cache cannot be trusted.
   * Corrupt and partial records are treated as misses instead of errors.
   */
  public static Entry lookup(File destination, String url, Map<String, String> headers) {
    recoverInterruptedCommit(destination);
    if (!destination.isFile()) {
      return null;
    }

    File metadata = metadataFile(destination);
    cleanupMetadataTemps(metadata);
    recoverInterruptedMetadata(metadata);
    File pending = pendingMetadataFile(destination);
    cleanupMetadataTemps(pending);
    recoverInterruptedMetadata(pending);

    Entry pendingEntry = readMetadata(pending, url);
    if (pendingEntry != null && matches(pendingEntry, destination, url, headers)) {
      if (writeBestEffort(destination, pendingEntry)) {
        pending.delete();
      }
      return pendingEntry;
    }
    pending.delete();

    Entry entry = readMetadata(metadata, url);
    if (entry != null && matches(entry, destination, url, headers)) {
      return entry;
    }
    if (metadata.isFile()) {
      metadata.delete();
    }

    for (String suffix : LEGACY_METADATA_SUFFIXES) {
      File legacy = new File(destination.getPath() + suffix);
      if (!legacy.isFile()) {
        continue;
      }
      Entry legacyEntry = readMetadata(legacy, url);
      if (legacyEntry != null && matches(legacyEntry, destination, url, headers)) {
        writeBestEffort(destination, legacyEntry);
        return legacyEntry;
      }
      legacy.delete();
    }

    return null;
  }

  public static File createPartial(File destination, String url) {
    File parent = destination.getParentFile();
    if (parent != null) {
      parent.mkdirs();
    }
    File temp = new File(
        parent,
        partialPrefix(destination, url) + UUID.randomUUID().toString() + PART_SUFFIX);
    return temp;
  }

  /**
   * Removes partial files left by an earlier process for this destination.
   * The current temp file, when supplied, is preserved.
   */
  public static void cleanupPartials(File destination, String url, File keep) {
    File parent = destination.getParentFile();
    if (parent == null || !parent.isDirectory()) {
      return;
    }
    String prefix = partialPrefix(destination, url);
    File[] files = parent.listFiles();
    if (files == null) {
      return;
    }
    for (File file : files) {
      if (file.isFile()
          && file.getName().startsWith(prefix)
          && file.getName().endsWith(PART_SUFFIX)
          && (keep == null || !file.getAbsoluteFile().equals(keep.getAbsoluteFile()))) {
        file.delete();
      }
    }
  }

  /**
   * Reclaims abandoned partial files in a cache directory. Active downloads
   * keep their temp files recent, so only sufficiently old files are removed.
   */
  public static void cleanupPartials(File directory, long minimumAgeMs, File keep) {
    if (directory == null || !directory.isDirectory()) {
      return;
    }
    long now = System.currentTimeMillis();
    File[] files = directory.listFiles();
    if (files == null) {
      return;
    }
    for (File file : files) {
      if (!file.isFile()
          || !file.getName().startsWith(PART_PREFIX)
          || !file.getName().endsWith(PART_SUFFIX)
          || (keep != null && file.getAbsoluteFile().equals(keep.getAbsoluteFile()))) {
        continue;
      }
      if (minimumAgeMs <= 0 || now - file.lastModified() >= minimumAgeMs) {
        file.delete();
      }
    }
  }

  /**
   * Atomically replaces the destination with a fully written temp file.
   * The old destination is preserved if either rename fails.
   */
  public static boolean commit(File temp, File destination) {
    if (!temp.isFile() || temp.length() <= 0) {
      return false;
    }

    File backup = backupFile(destination);
    boolean hadDestination = destination.isFile();
    boolean movedDestination = false;

    if (hadDestination) {
      backup.delete();
      if (!destination.renameTo(backup)) {
        return false;
      }
      movedDestination = true;
    }

    if (!temp.renameTo(destination)) {
      if (movedDestination) {
        backup.renameTo(destination);
      }
      return false;
    }

    if (movedDestination) {
      backup.delete();
    }
    return true;
  }

  public static void recoverInterruptedCommit(File destination) {
    if (destination.isFile()) {
      backupFile(destination).delete();
      return;
    }
    File backup = backupFile(destination);
    if (backup.isFile()) {
      backup.renameTo(destination);
    }
  }

  public static Entry createEntry(String url, Map<String, String> headers, long size,
                                  String sha256, int statusCode) {
    return new Entry(
        url,
        headersFingerprint(headers),
        size,
        sha256,
        statusCode,
        System.currentTimeMillis());
  }

  /**
   * Metadata is an optimization, never a condition for a successful download.
   */
  public static boolean writeBestEffort(File destination, Entry entry) {
    if (entry == null) {
      return false;
    }

    return writeMetadataBestEffort(metadataFile(destination), entry);
  }

  /**
   * Records a downloaded candidate before the destination rename. If the
   * process dies around the commit, lookup can promote a matching pending
   * record or discard it when the old destination is still in place.
   */
  public static boolean writePendingBestEffort(File destination, Entry entry) {
    if (entry == null) {
      return false;
    }
    return writeMetadataBestEffort(pendingMetadataFile(destination), entry);
  }

  public static void clearPending(File destination) {
    pendingMetadataFile(destination).delete();
  }

  private static boolean writeMetadataBestEffort(File metadata, Entry entry) {
    File temp = new File(metadata.getPath() + ".tmp-" + UUID.randomUUID().toString());
    File backup = new File(metadata.getPath() + ".old");
    Properties properties = new Properties();
    properties.setProperty("version", METADATA_VERSION);
    properties.setProperty("url", entry.url);
    properties.setProperty("headers", entry.headersFingerprint == null
        ? "" : entry.headersFingerprint);
    properties.setProperty("size", Long.toString(entry.size));
    properties.setProperty("sha256", entry.sha256 == null ? "" : entry.sha256);
    properties.setProperty("statusCode", Integer.toString(entry.statusCode));
    properties.setProperty("updatedAt", Long.toString(entry.updatedAt));
    properties.setProperty("complete", "true");

    OutputStream output = null;
    try {
      output = new FileOutputStream(temp);
      properties.store(output, "RNFS download cache");
      output.flush();
      if (output instanceof FileOutputStream) {
        ((FileOutputStream) output).getFD().sync();
      }
      output.close();
      output = null;

      if (metadata.isFile()) {
        backup.delete();
        if (!metadata.renameTo(backup)) {
          temp.delete();
          return false;
        }
      }
      if (!temp.renameTo(metadata)) {
        if (backup.isFile()) {
          backup.renameTo(metadata);
        }
        temp.delete();
        return false;
      } else {
        backup.delete();
      }
      return true;
    } catch (Exception ignored) {
      temp.delete();
      return false;
    } finally {
      if (output != null) {
        try {
          output.close();
        } catch (IOException ignored) {
        }
      }
    }
  }

  static String cacheKey(String url, File destination, Map<String, String> headers) {
    return url + "\n" + destination.getAbsolutePath() + "\n" + headersFingerprint(headers);
  }

  static String sha256(File file) {
    InputStream input = null;
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      input = new FileInputStream(file);
      byte[] buffer = new byte[8192];
      int read;
      while ((read = input.read(buffer)) != -1) {
        digest.update(buffer, 0, read);
      }
      return hex(digest.digest());
    } catch (Exception ex) {
      return null;
    } finally {
      if (input != null) {
        try {
          input.close();
        } catch (IOException ignored) {
        }
      }
    }
  }

  private static boolean matches(Entry entry, File destination, String url,
                                 Map<String, String> headers) {
    if (entry.size <= 0 || !destination.isFile() || destination.length() != entry.size) {
      return false;
    }
    if (url != null && entry.url != null && !url.equals(entry.url)) {
      return false;
    }
    String expectedHeaders = headersFingerprint(headers);
    if (entry.headersFingerprint != null
        && !entry.headersFingerprint.isEmpty()
        && !entry.headersFingerprint.equals(expectedHeaders)) {
      return false;
    }
    if (entry.sha256 != null && !entry.sha256.isEmpty()) {
      String actual = sha256(destination);
      if (!entry.sha256.equalsIgnoreCase(actual)) {
        return false;
      }
    }
    return true;
  }

  private static Entry readMetadata(File metadata, String requestedUrl) {
    if (!metadata.isFile()) {
      return null;
    }

    String contents = readText(metadata);
    if (contents == null) {
      return null;
    }

    Properties properties = new Properties();
    try {
      properties.load(new java.io.StringReader(contents));
    } catch (Exception ignored) {
    }

    String url = firstProperty(
        properties, "url", "fromUrl", "sourceUrl", "remoteUrl", "source", "sourceURI");
    String headers = firstProperty(
        properties, "headers", "headersFingerprint", "requestHeadersHash", "identity");
    long size = firstLong(
        properties, -1, "size", "contentLength", "bytesWritten", "fileSize",
        "length", "totalBytes", "totalSize", "expectedContentLength");
    String sha256 = firstProperty(properties, "sha256", "hash", "checksum", "digest");
    int statusCode = (int) firstLong(properties, 200, "statusCode", "status", "httpStatus");
    long updatedAt = firstLong(
        properties, 0, "updatedAt", "lastModified", "timestamp", "createdAt", "date");
    String complete = firstProperty(
        properties, "complete", "committed", "valid", "state");

    if (url == null) {
      url = jsonValue(
          contents, "url", "fromUrl", "sourceUrl", "remoteUrl", "source", "sourceURI");
    }
    if (headers == null) {
      headers = jsonValue(
          contents, "headers", "headersFingerprint", "requestHeadersHash", "identity");
    }
    if (size <= 0) {
      size = jsonLong(
          contents, -1, "size", "contentLength", "bytesWritten", "fileSize",
          "length", "totalBytes", "totalSize", "expectedContentLength");
    }
    if (sha256 == null) {
      sha256 = jsonValue(contents, "sha256", "hash", "checksum", "digest");
    }
    if (statusCode == 200) {
      statusCode = (int) jsonLong(contents, 200, "statusCode", "status", "httpStatus");
    }
    if (updatedAt == 0) {
      updatedAt = jsonLong(
          contents, 0, "updatedAt", "lastModified", "timestamp", "createdAt", "date");
    }
    if (complete == null) {
      complete = jsonValue(contents, "complete", "committed", "valid", "state");
    }

    if (url == null) {
      return null;
    }
    if (requestedUrl != null && !requestedUrl.equals(url)) {
      return null;
    }
    if (complete != null && !"true".equalsIgnoreCase(complete)
        && !"1".equals(complete) && !"yes".equalsIgnoreCase(complete)) {
      return null;
    }
    if (size <= 0) {
      return null;
    }
    return new Entry(url, headers, size, sha256, statusCode, updatedAt);
  }

  private static String partialPrefix(File destination, String url) {
    String name = destination.getName();
    if (name.length() > 40) {
      name = name.substring(0, 40);
    }
    return PART_PREFIX + name + "-" + shortHash(url) + "-";
  }

  private static String shortHash(String value) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      byte[] bytes = digest.digest((value == null ? "" : value).getBytes("UTF-8"));
      return hex(bytes).substring(0, 12);
    } catch (Exception ex) {
      return Integer.toHexString(value == null ? 0 : value.hashCode());
    }
  }

  private static File metadataFile(File destination) {
    return new File(destination.getPath() + METADATA_SUFFIX);
  }

  private static File pendingMetadataFile(File destination) {
    return new File(destination.getPath() + PENDING_SUFFIX);
  }

  private static void recoverInterruptedMetadata(File metadata) {
    File backup = new File(metadata.getPath() + ".old");
    if (metadata.isFile()) {
      backup.delete();
    } else if (backup.isFile()) {
      backup.renameTo(metadata);
    }
  }

  private static void cleanupMetadataTemps(File metadata) {
    File parent = metadata.getParentFile();
    if (parent == null || !parent.isDirectory()) {
      return;
    }
    String prefix = metadata.getName() + ".tmp-";
    File[] files = parent.listFiles();
    if (files == null) {
      return;
    }
    for (File file : files) {
      if (file.isFile() && file.getName().startsWith(prefix)) {
        file.delete();
      }
    }
  }

  private static File backupFile(File destination) {
    return new File(destination.getPath() + BACKUP_SUFFIX);
  }

  private static String firstProperty(Properties properties, String... keys) {
    for (String key : keys) {
      String value = properties.getProperty(key);
      if (value != null && !value.trim().isEmpty()) {
        return value.trim();
      }
    }
    return null;
  }

  private static long firstLong(Properties properties, long fallback, String... keys) {
    for (String key : keys) {
      String value = properties.getProperty(key);
      if (value != null && !value.trim().isEmpty()) {
        try {
          return Long.parseLong(value.trim());
        } catch (NumberFormatException ignored) {
        }
      }
    }
    return fallback;
  }

  private static String jsonValue(String contents, String... keys) {
    for (String key : keys) {
      Matcher matcher = Pattern.compile(
          "\"" + Pattern.quote(key) + "\"\\s*:\\s*\"([^\"]*)\"").matcher(contents);
      if (matcher.find()) {
        return matcher.group(1);
      }
    }
    return null;
  }

  private static long jsonLong(String contents, long fallback, String... keys) {
    for (String key : keys) {
      Matcher matcher = Pattern.compile(
          "\"" + Pattern.quote(key) + "\"\\s*:\\s*([0-9]+)").matcher(contents);
      if (matcher.find()) {
        try {
          return Long.parseLong(matcher.group(1));
        } catch (NumberFormatException ignored) {
        }
      }
    }
    return fallback;
  }

  private static String readText(File file) {
    InputStream input = null;
    try {
      input = new FileInputStream(file);
      ByteArrayOutputStream output = new ByteArrayOutputStream();
      byte[] buffer = new byte[8192];
      int read;
      while ((read = input.read(buffer)) != -1) {
        output.write(buffer, 0, read);
      }
      return output.toString("UTF-8");
    } catch (Exception ex) {
      return null;
    } finally {
      if (input != null) {
        try {
          input.close();
        } catch (IOException ignored) {
        }
      }
    }
  }

  private static String headersFingerprint(Map<String, String> headers) {
    if (headers == null || headers.isEmpty()) {
      return "";
    }
    TreeMap<String, String> ordered = new TreeMap<>();
    for (Map.Entry<String, String> entry : headers.entrySet()) {
      if (entry.getKey() != null) {
        ordered.put(
            entry.getKey().toLowerCase(Locale.US),
            entry.getValue() == null ? "" : entry.getValue());
      }
    }
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      for (Map.Entry<String, String> entry : ordered.entrySet()) {
        digest.update(entry.getKey().getBytes("UTF-8"));
        digest.update((byte) ':');
        digest.update(entry.getValue().getBytes("UTF-8"));
        digest.update((byte) '\n');
      }
      return hex(digest.digest());
    } catch (Exception ex) {
      return ordered.toString();
    }
  }

  private static String hex(byte[] bytes) {
    StringBuilder result = new StringBuilder(bytes.length * 2);
    for (byte value : bytes) {
      result.append(String.format("%02x", value & 0xff));
    }
    return result.toString();
  }
}
