package com.linkchat.conversation;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

@Data
@TableName("im_conversation")
public class Conversation {

    public static final int TYPE_SINGLE = 1;
    public static final int TYPE_GROUP = 2;

    @TableId(type = IdType.AUTO)
    private Long id;
    private Integer type;
    private String name;
    private Long ownerId;
    private String bizKey;
    private Long lastSeq;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
