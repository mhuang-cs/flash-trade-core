package com.mhuang.hct.infra.mapper;

import com.mhuang.hct.domain.entity.LocalTxLogDO;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

@Mapper
public interface LocalTxLogMapper {
    @Insert("""
            INSERT INTO t_local_tx_log (tx_id, order_no, biz_type, tx_status, payload_json)
            VALUES (#{txId}, #{orderNo}, #{bizType}, #{txStatus}, #{payloadJson})
            """)
    int insert(LocalTxLogDO record);

    @Select("SELECT tx_id, order_no, biz_type, tx_status, payload_json, created_at FROM t_local_tx_log WHERE tx_id = #{txId}")
    LocalTxLogDO selectByTxId(@Param("txId") String txId);
}