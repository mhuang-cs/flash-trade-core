package com.mhuang.hct.infra.mq;

import com.mhuang.hct.domain.entity.LocalTxLogDO;
import com.mhuang.hct.infra.mapper.LocalTxLogMapper;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.apis.producer.TransactionChecker;
import org.apache.rocketmq.client.apis.producer.TransactionResolution;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * RocketMQ 5.x 事务消息回查监听器（对应 4.x TransactionListener.checkLocalTransaction）。
 * 依据数据库 t_local_tx_log 真实提交状态决定 COMMIT / ROLLBACK，并对在途慢事务保留宽限期防止误杀。
 */
@Component
public class OrderTransactionListener implements TransactionChecker {

    private static final Logger log = LoggerFactory.getLogger(OrderTransactionListener.class);
    public static final String PROP_TX_ID = "hct_tx_id";
    public static final String PROP_SEND_EPOCH_MS = "hct_send_epoch_ms";

    private final LocalTxLogMapper localTxLogMapper;
    private final long graceMillis;

    public OrderTransactionListener(LocalTxLogMapper localTxLogMapper,
                                    @Value("${hct.trade.tx-check-grace-seconds:15}") long graceSeconds) {
        this.localTxLogMapper = localTxLogMapper;
        this.graceMillis = graceSeconds * 1000L;
    }

    @Override
    public TransactionResolution check(MessageView messageView) {
        String txId = messageView.getProperties().get(PROP_TX_ID);
        if (txId == null || txId.isBlank()) {
            log.warn("Missing hct_tx_id in half messageId={}, force ROLLBACK", messageView.getMessageId());
            return TransactionResolution.ROLLBACK;
        }
        LocalTxLogDO record = localTxLogMapper.selectByTxId(txId);
        if (record != null) {
            if (Integer.valueOf(LocalTxLogDO.STATUS_COMMITTED).equals(record.getTxStatus())) {
                log.info("Transaction checkback hit COMMITTED txId={}, orderNo={}", txId, record.getOrderNo());
                return TransactionResolution.COMMIT;
            }
            return TransactionResolution.ROLLBACK;
        }
        // 未查到凭证时，检查是否在宽限期内（避免本地 DB 事务仍在执行中就被 Broker 提前回滚）
        long sendEpoch = Long.parseLong(messageView.getProperties().getOrDefault(PROP_SEND_EPOCH_MS, "0"));
        if (sendEpoch > 0 && (System.currentTimeMillis() - sendEpoch) < graceMillis) {
            log.debug("Transaction checkback within grace window txId={}, returning UNKNOWN", txId);
            return TransactionResolution.UNKNOWN;
        }
        log.warn("Transaction checkback expired without local commit txId={}, returning ROLLBACK", txId);
        return TransactionResolution.ROLLBACK;
    }
}