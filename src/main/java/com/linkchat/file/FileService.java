package com.linkchat.file;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.linkchat.common.api.ApiException;
import com.linkchat.config.LinkChatProperties;
import com.linkchat.conversation.ConversationService;
import com.linkchat.file.dto.CompleteUploadResponse;
import com.linkchat.file.dto.InitUploadRequest;
import com.linkchat.file.dto.InitUploadResponse;
import com.linkchat.file.dto.PartsResponse;
import com.linkchat.message.Message;
import com.linkchat.message.MessageMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class FileService {

    private static final DateTimeFormatter MONTH_FORMAT = DateTimeFormatter.ofPattern("yyyyMM");

    private final FileObjectMapper fileMapper;
    private final MinioStorage storage;
    private final LinkChatProperties properties;
    private final ConversationService conversationService;
    private final MessageMapper messageMapper;
    private final JdbcTemplate jdbc;

    @Transactional(rollbackFor = Exception.class)
    public InitUploadResponse init(long userId, InitUploadRequest request) {
        if (request.getSize() > properties.getFile().getMaxFileSize()) {
            throw ApiException.badRequest("file exceeds max size");
        }
        String sha256 = request.getSha256().toLowerCase();
        FileObject existing = fileMapper.selectOne(new LambdaQueryWrapper<FileObject>()
                .eq(FileObject::getUploaderId, userId)
                .eq(FileObject::getSha256, sha256)
                .eq(FileObject::getStatus, FileObject.STATUS_ACTIVE)
                .orderByDesc(FileObject::getId)
                .last("LIMIT 1"));
        if (existing != null) {
            String url = storage.presignGet(existing.getObjectKey());
            return new InitUploadResponse(existing.getId(), null, 0, 0, true, url);
        }

        long chunkSize = properties.getFile().getChunkSize();
        int totalParts = (int) ((request.getSize() + chunkSize - 1) / chunkSize);
        if (totalParts > properties.getFile().getMaxParts()) {
            throw ApiException.badRequest("file has too many chunks");
        }

        FileObject file = new FileObject();
        file.setUploadId(UUID.randomUUID().toString());
        file.setUploaderId(userId);
        file.setFileName(request.getFileName());
        file.setContentType(request.getContentType());
        file.setSize(request.getSize());
        file.setSha256(sha256);
        file.setBucket(properties.getFile().getBucket());
        file.setStatus(FileObject.STATUS_UPLOADING);
        fileMapper.insert(file);
        return new InitUploadResponse(file.getId(), file.getUploadId(), chunkSize, totalParts, false, null);
    }

    public PartsResponse listParts(long userId, String uploadId) {
        FileObject file = requireUpload(userId, uploadId);
        if (!FileObject.STATUS_UPLOADING.equals(file.getStatus())) {
            throw ApiException.conflict("upload is not in progress");
        }
        long chunkSize = properties.getFile().getChunkSize();
        int totalParts = (int) ((file.getSize() + chunkSize - 1) / chunkSize);
        try {
            Set<Integer> uploaded = storage.listUploadedParts(uploadId);
            List<PartsResponse.PartUrl> missing = new ArrayList<>();
            for (int part = 1; part <= totalParts; part++) {
                if (!uploaded.contains(part)) {
                    missing.add(new PartsResponse.PartUrl(part,
                            storage.presignPut(storage.partKey(uploadId, part))));
                }
            }
            return new PartsResponse(chunkSize, totalParts,
                    uploaded.stream().sorted().toList(), missing);
        } catch (Exception e) {
            log.error("list parts failed upload={}", uploadId, e);
            throw ApiException.internal("storage operation failed");
        }
    }

    public CompleteUploadResponse complete(long userId, String uploadId) {
        FileObject file = requireUpload(userId, uploadId);
        if (!FileObject.STATUS_UPLOADING.equals(file.getStatus())) {
            throw ApiException.conflict("upload is not in progress");
        }
        long chunkSize = properties.getFile().getChunkSize();
        int totalParts = (int) ((file.getSize() + chunkSize - 1) / chunkSize);
        try {
            Set<Integer> uploaded = storage.listUploadedParts(uploadId);
            if (uploaded.size() != totalParts) {
                throw ApiException.badRequest("missing chunks: uploaded " + uploaded.size() + "/" + totalParts);
            }
            String month = LocalDate.now(ZoneOffset.UTC).format(MONTH_FORMAT);
            String targetKey = "files/" + month + "/" + file.getId();
            storage.compose(uploadId, new ArrayList<>(uploaded), targetKey);
            long actualSize = storage.statSize(targetKey);
            if (actualSize != file.getSize()) {
                storage.removeObject(targetKey);
                throw ApiException.badRequest("uploaded size mismatch: expected " + file.getSize()
                        + " but got " + actualSize);
            }
            jdbc.update("""
                    UPDATE im_file SET status = 'ACTIVE', object_key = ?, updated_at = CURRENT_TIMESTAMP(3)
                    WHERE id = ?
                    """, targetKey, file.getId());
            try {
                storage.removePrefix(uploadId);
            } catch (Exception e) {
                log.warn("chunk cleanup failed upload={} (lifecycle will expire them)", uploadId);
            }
            String url = storage.presignGet(targetKey);
            return new CompleteUploadResponse(file.getId(), url, file.getSize(), file.getSha256(),
                    file.getContentType());
        } catch (ApiException e) {
            throw e;
        } catch (Exception e) {
            log.error("complete upload failed upload={}", uploadId, e);
            throw ApiException.internal("storage operation failed");
        }
    }

    public void abort(long userId, String uploadId) {
        FileObject file = requireUpload(userId, uploadId);
        try {
            storage.removePrefix(uploadId);
        } catch (Exception e) {
            log.warn("abort cleanup failed upload={}", uploadId);
        }
        jdbc.update("UPDATE im_file SET status = 'CLEANED' WHERE id = ?", file.getId());
    }

    public String downloadUrl(long userId, long fileId) {
        FileObject file = requireFile(fileId);
        if (!FileObject.STATUS_ACTIVE.equals(file.getStatus()) || file.getObjectKey() == null) {
            throw ApiException.notFound("file not found");
        }
        if (file.getMessageId() != null) {
            Message message = messageMapper.selectById(file.getMessageId());
            if (message == null) {
                throw ApiException.notFound("file not found");
            }
            conversationService.assertMember(message.getConversationId(), userId);
        } else if (file.getUploaderId() != userId) {
            throw ApiException.forbidden("file is not attached to a conversation you can access");
        }
        return storage.presignGet(file.getObjectKey());
    }

    public FileObject validateAttachment(long fileId, long senderId) {
        FileObject file = requireFile(fileId);
        if (!FileObject.STATUS_ACTIVE.equals(file.getStatus()) || file.getObjectKey() == null) {
            throw ApiException.badRequest("file is not ready");
        }
        if (file.getUploaderId() != senderId) {
            throw ApiException.forbidden("cannot attach another user's upload");
        }
        return file;
    }

    private FileObject requireUpload(long userId, String uploadId) {
        FileObject file = fileMapper.selectOne(new LambdaQueryWrapper<FileObject>()
                .eq(FileObject::getUploadId, uploadId).last("LIMIT 1"));
        if (file == null) {
            throw ApiException.notFound("upload not found");
        }
        if (file.getUploaderId() != userId) {
            throw ApiException.forbidden("upload belongs to another user");
        }
        return file;
    }

    private FileObject requireFile(long fileId) {
        FileObject file = fileMapper.selectById(fileId);
        if (file == null) {
            throw ApiException.notFound("file not found");
        }
        return file;
    }
}
