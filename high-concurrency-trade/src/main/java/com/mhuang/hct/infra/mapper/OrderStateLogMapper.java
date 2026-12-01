package com.mhuang.hct.infra.mapper;

import com.mhuang.hct.domain.entity.OrderStateLogDO;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;

@Mapper
public interface OrderStateLogMapper {
    @Insert("""
            INSERT INTO t_order_state_log (order_no, from_state, to_state, event, operator, trace_id, ext_json)
            VALUES (#{orderNo}, #{fromState}, #{toState}, #{event}, #{operator}, #{traceId}, #{extJson})
            """)
    int insert(OrderStateLogDO log);
}