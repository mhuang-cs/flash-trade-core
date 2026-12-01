package com.mhuang.hct.infra.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface SkuStockMapper {
    /**
     * 热点 SKU 落库扣减：放弃 version CAS，改用无版本号条件更新，彻底消除自旋风暴
     */
    int freezeStockConditionally(@Param("skuId") Long skuId, @Param("quantity") int quantity);

    /**
     * 支付成功后核销冻结库存
     */
    int confirmDeductFrozenStock(@Param("skuId") Long skuId, @Param("quantity") int quantity);

    /**
     * 超时未支付关单：原子释放冻结库存回可用库存
     */
    int releaseFrozenStock(@Param("skuId") Long skuId, @Param("quantity") int quantity);
}