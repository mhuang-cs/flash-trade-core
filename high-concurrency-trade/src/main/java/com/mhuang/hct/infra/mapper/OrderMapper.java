package com.mhuang.hct.infra.mapper;

import com.mhuang.hct.domain.entity.OrderDO;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface OrderMapper {
    int insert(OrderDO order);

    OrderDO selectByOrderNo(@Param("orderNo") String orderNo);

    OrderDO selectByIdemToken(@Param("idemToken") String idemToken);

    /**
     * 订单状态变更采用 version 乐观锁：
     * WHERE order_no = #{orderNo} AND status = #{expectedStatus} AND version = #{expectedVersion}
     */
    int updateStatusWithOptimisticLock(@Param("orderNo") String orderNo,
                                       @Param("expectedStatus") String expectedStatus,
                                       @Param("targetStatus") String targetStatus,
                                       @Param("expectedVersion") int expectedVersion,
                                       @Param("payTxNo") String payTxNo);
}