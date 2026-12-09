package com.etldsl.spark;

import java.io.IOException;
import java.nio.file.Files;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

/** Local Spark jobs use the caller's Windows ACLs without Hadoop's optional native tools. */
public final class WindowsLocalFileSystem extends RawLocalFileSystem {
    @Override
    public void setPermission(Path path, FsPermission permission) {
        // Windows inherits the parent directory's ACL when a local file is created.
    }

    @Override
    public FileStatus[] listStatus(Path path) throws IOException {
        var local = pathToFile(path).toPath();
        if (!Files.isDirectory(local)) {
            return new FileStatus[]{getFileStatus(path)};
        }
        try (var entries = Files.newDirectoryStream(local)) {
            var statuses = new java.util.ArrayList<FileStatus>();
            for (var entry : entries) {
                statuses.add(getFileStatus(new Path(entry.toUri())));
            }
            return statuses.toArray(FileStatus[]::new);
        }
    }
}
