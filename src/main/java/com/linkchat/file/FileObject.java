package com.linkchat.file;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

@Data
@TableName("im_file")
public class FileObject {

    public static final String STATUS_UPLOADING = "UPLOADING";
    public static final String STATUS_ACTIVE = "ACTIVE";
    public static final String STATUS_CLEANED = "CLEANED";

    @TableId(type = IdType.AUTO)
    private Long id;
    private String uploadId;
    private Long uploaderId;
    private String fileName;
    private String contentType;
    private Long size;
    private String sha256;
    private String bucket;
    private String objectKey;
    private String status;
    private Long messageId;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
