package com.linkchat.file;

import com.linkchat.config.LinkChatProperties;
import io.minio.BucketExistsArgs;
import io.minio.ComposeObjectArgs;
import io.minio.ComposeSource;
import io.minio.CopyObjectArgs;
import io.minio.CopySource;
import io.minio.GetPresignedObjectUrlArgs;
import io.minio.ListObjectsArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import io.minio.RemoveObjectArgs;
import io.minio.RemoveObjectsArgs;
import io.minio.SetBucketLifecycleArgs;
import io.minio.StatObjectArgs;
import io.minio.http.Method;
import io.minio.messages.DeleteError;
import io.minio.messages.DeleteObject;
import io.minio.messages.Expiration;
import io.minio.messages.Item;
import io.minio.messages.LifecycleConfiguration;
import io.minio.messages.LifecycleRule;
import io.minio.messages.RuleFilter;
import io.minio.messages.Status;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * MinIO primitives for chunked direct upload. Each chunk is its own object
 * under uploads/{uploadId}/, clients PUT them via presigned URLs, and completion
 * composes the final object server-side. Abandoned chunks are also expired by
 * the bucket lifecycle rule configured in docker-compose.
 */
@Slf4j
@Component
public class MinioStorage {

    private final LinkChatProperties properties;
    private final MinioClient minioClient;
    private final MinioClient publicMinioClient;

    public MinioStorage(LinkChatProperties properties,
                        @Qualifier("minioClient") MinioClient minioClient,
                        @Qualifier("publicMinioClient") MinioClient publicMinioClient) {
        this.properties = properties;
        this.minioClient = minioClient;
        this.publicMinioClient = publicMinioClient;
    }

    private String bucket() {
        return properties.getFile().getBucket();
    }

    @PostConstruct
    void initBucket() {
        try {
            ensureBucket();
        } catch (Exception e) {
            log.warn("object store bucket init failed (will retry on first use): {}", e.getMessage());
            return;
        }
        try {
            LifecycleRule rule = new LifecycleRule(
                    Status.ENABLED,
                    null,
                    new Expiration((java.time.ZonedDateTime) null, 1, null),
                    new RuleFilter("uploads/"),
                    "expire-upload-chunks",
                    null, null, null);
            minioClient.setBucketLifecycle(SetBucketLifecycleArgs.builder()
                    .bucket(bucket())
                    .config(new LifecycleConfiguration(java.util.List.of(rule)))
                    .build());
            log.info("object store lifecycle: uploads/ expires after 1 day");
        } catch (Exception e) {
            log.warn("object store lifecycle init skipped: {}", e.getMessage());
        }
    }

    public void ensureBucket() throws Exception {
        boolean exists = minioClient.bucketExists(BucketExistsArgs.builder().bucket(bucket()).build());
        if (!exists) {
            minioClient.makeBucket(MakeBucketArgs.builder().bucket(bucket()).build());
            log.info("created object store bucket {}", bucket());
        }
    }

    public String partKey(String uploadId, int partNumber) {
        return "uploads/" + uploadId + "/part-" + partNumber;
    }

    public Set<Integer> listUploadedParts(String uploadId) throws Exception {
        String prefix = "uploads/" + uploadId + "/";
        Iterable<io.minio.Result<Item>> results = minioClient.listObjects(ListObjectsArgs.builder()
                .bucket(bucket()).prefix(prefix).recursive(true).build());
        Set<Integer> parts = new HashSet<>();
        for (io.minio.Result<Item> result : results) {
            Item item = result.get();
            String name = item.objectName().substring(prefix.length());
            if (name.startsWith("part-")) {
                try {
                    parts.add(Integer.parseInt(name.substring(5)));
                } catch (NumberFormatException ignored) {
                }
            }
        }
        return parts;
    }

    public String presignPut(String objectKey) {
        try {
            return publicMinioClient.getPresignedObjectUrl(GetPresignedObjectUrlArgs.builder()
                    .method(Method.PUT)
                    .bucket(bucket())
                    .object(objectKey)
                    .expiry(properties.getFile().getPresignExpiryMinutes(), TimeUnit.MINUTES)
                    .build());
        } catch (Exception e) {
            throw new IllegalStateException("presign put failed", e);
        }
    }

    public String presignGet(String objectKey) {
        try {
            return publicMinioClient.getPresignedObjectUrl(GetPresignedObjectUrlArgs.builder()
                    .method(Method.GET)
                    .bucket(bucket())
                    .object(objectKey)
                    .expiry(properties.getFile().getPresignExpiryMinutes(), TimeUnit.MINUTES)
                    .build());
        } catch (Exception e) {
            throw new IllegalStateException("presign get failed", e);
        }
    }

    public void compose(String uploadId, List<Integer> partNumbers, String targetKey) throws Exception {
        List<Integer> sorted = partNumbers.stream().sorted().toList();
        if (sorted.size() == 1) {
            minioClient.copyObject(CopyObjectArgs.builder()
                    .bucket(bucket())
                    .object(targetKey)
                    .source(CopySource.builder()
                            .bucket(bucket())
                            .object(partKey(uploadId, sorted.get(0)))
                            .build())
                    .build());
            return;
        }
        List<ComposeSource> sources = sorted.stream()
                .map(number -> ComposeSource.builder()
                        .bucket(bucket())
                        .object(partKey(uploadId, number))
                        .build())
                .toList();
        minioClient.composeObject(ComposeObjectArgs.builder()
                .bucket(bucket())
                .object(targetKey)
                .sources(sources)
                .build());
    }

    public long statSize(String objectKey) throws Exception {
        return minioClient.statObject(StatObjectArgs.builder()
                .bucket(bucket()).object(objectKey).build()).size();
    }

    public void removePrefix(String uploadId) throws Exception {
        String prefix = "uploads/" + uploadId + "/";
        List<DeleteObject> objects = new ArrayList<>();
        for (io.minio.Result<Item> result : minioClient.listObjects(ListObjectsArgs.builder()
                .bucket(bucket()).prefix(prefix).recursive(true).build())) {
            objects.add(new DeleteObject(result.get().objectName()));
        }
        if (objects.isEmpty()) {
            return;
        }
        Iterable<io.minio.Result<DeleteError>> results = minioClient.removeObjects(RemoveObjectsArgs.builder()
                .bucket(bucket()).objects(objects).build());
        for (io.minio.Result<DeleteError> ignored : results) {
            ignored.get(); // force each delete through the lazy iterator
        }
    }

    public void removeObject(String objectKey) throws Exception {
        minioClient.removeObject(RemoveObjectArgs.builder()
                .bucket(bucket()).object(objectKey).build());
    }
}
