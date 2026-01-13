package com.appsdeveloperblog.orders.saga;

import com.appsdeveloperblog.core.dto.commands.*;
import com.appsdeveloperblog.core.dto.events.*;
import com.appsdeveloperblog.core.dto.events.OrderCreatedEvent;
import com.appsdeveloperblog.core.types.OrderStatus;
import com.appsdeveloperblog.orders.service.OrderHistoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@KafkaListener(topics = {"${orders.events.topic.name}",
        "${products.events.topic.name}",
        "${payment.events.topic.name}"
})
public class OrderSaga {

    private final KafkaTemplate<String,Object> kafkaTemplate;

    private final Logger log = LoggerFactory.getLogger(this.getClass());
    private final String productCommandTopicName;

    private final String paymentsCommandTopicName;

    private final OrderHistoryService orderHistoryService;

    private final  String ordersCommandsTopicName;

    public OrderSaga(KafkaTemplate<String, Object> kafkaTemplate,
                     @Value("${products.commands.topic.name}") String productCommandTopicName,
                     @Value(("${payments.commands.topic.name}")) String paymentsCommandTopicName,
                     OrderHistoryService orderHistoryService1,
                     @Value("${orders.commands.topic.name}") String ordersCommandsTopicName) {
        this.kafkaTemplate = kafkaTemplate;
        this.productCommandTopicName = productCommandTopicName;
        this.paymentsCommandTopicName = paymentsCommandTopicName;
        this.orderHistoryService = orderHistoryService1;
        this.ordersCommandsTopicName = ordersCommandsTopicName;
    }


    @KafkaHandler
    public void handleEvent(@Payload OrderCreatedEvent event){

        ReservedProductCommand command = new ReservedProductCommand(
         event.getProductId(),
                event.getProductQuantity(),
                event.getOrderId()
        );

        kafkaTemplate.send(productCommandTopicName,command);
        orderHistoryService.add(event.getOrderId(), OrderStatus.CREATED);
    }

    @KafkaHandler
    public void handleEvent(@Payload ProductReservedEvent event){

        ProcessPaymentCommand command = new ProcessPaymentCommand(
                event.getProductId(),event.getOrderId(),event.getProductPrice(),event.getProductQuantity()
        );
        kafkaTemplate.send(paymentsCommandTopicName,command);
    }

    @KafkaHandler
    public void handleEvent(@Payload PaymentProcessedEvent event){

        ApproveOrderCommand command = new ApproveOrderCommand(event.getOrderId());
        kafkaTemplate.send(ordersCommandsTopicName,command);
    }

    @KafkaHandler
    public void handleEvent(@Payload OrderApprovedEvent event){
        log.info("OrderApprovedEvent received for {}", event.getOrderId());
        orderHistoryService.add(event.getOrderId(),OrderStatus.APPROVED);
    }

    @KafkaHandler
    public void handleEvent(@Payload PaymentFailedEvent event){

        CancelProductReservationCommand cancelProductReservationCommand =
                new CancelProductReservationCommand(event.getProductId(),event.getOrderId(),event.getProductQuantity());
        kafkaTemplate.send(productCommandTopicName,cancelProductReservationCommand);
    }

    @KafkaHandler
    public void handleEvent(@Payload ProductReservationCancelledEvent event){
        RejectOrderCommand rejectOrderCommand = new RejectOrderCommand(event.getOrderId());
        kafkaTemplate.send(productCommandTopicName,rejectOrderCommand);
        orderHistoryService.add(event.getOrderId(),OrderStatus.REJECTED);
    }

}
