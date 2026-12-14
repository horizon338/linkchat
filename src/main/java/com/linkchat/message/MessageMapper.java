package com.linkchat.message;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

@Mapper
public interface MessageMapper extends BaseMapper<Message> {

    @Select("""
            SELECT * FROM im_message
            WHERE conversation_id = #{conversationId} AND seq > #{afterSeq}
            ORDER BY seq ASC LIMIT #{limit}
            """)
    List<Message> selectAfter(@Param("conversationId") long conversationId,
                              @Param("afterSeq") long afterSeq,
                              @Param("limit") int limit);

    @Select("""
            SELECT * FROM im_message
            WHERE conversation_id = #{conversationId}
            ORDER BY seq DESC LIMIT #{limit}
            """)
    List<Message> selectRecent(@Param("conversationId") long conversationId,
                               @Param("limit") int limit);

    @Select("SELECT COALESCE(MAX(seq), 0) FROM im_message WHERE conversation_id = #{conversationId}")
    long selectMaxSeq(@Param("conversationId") long conversationId);

    @Select("""
            SELECT * FROM im_message
            WHERE conversation_id = #{conversationId}
            ORDER BY seq DESC LIMIT 1
            """)
    Message selectLast(@Param("conversationId") long conversationId);
}
