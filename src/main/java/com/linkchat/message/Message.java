package com.linkchat.message;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

@Data
@TableName("im_message")
public class Message {

    @TableId(type = IdType.INPUT)
    private Long id;
    private Long conversationId;
    private Long seq;
    private Long senderId;
    private String clientMsgId;
    private String type;
    private String content;
    private Long fileId;
    private String extra;
    private String status;
    private LocalDateTime createdAt;
}
