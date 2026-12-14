package com.linkchat.conversation;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.linkchat.conversation.dto.MemberVO;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

@Mapper
public interface ConversationMemberMapper extends BaseMapper<ConversationMember> {

    @Select("SELECT user_id FROM im_conversation_member WHERE conversation_id = #{conversationId}")
    List<Long> selectUserIds(@Param("conversationId") long conversationId);

    @Select("""
            SELECT m.user_id AS userId, m.role AS role, u.username AS username, u.nickname AS nickname
            FROM im_conversation_member m
            INNER JOIN im_user u ON u.id = m.user_id
            WHERE m.conversation_id = #{conversationId}
            ORDER BY m.role DESC, m.id ASC
            """)
    List<MemberVO> selectMembers(@Param("conversationId") long conversationId);
}
