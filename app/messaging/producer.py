from faststream.rabbit import RabbitBroker, RabbitQueue

from app.core.config import get_settings

PAYMENTS_DLQ_QUEUE = RabbitQueue('payments.dlq', durable=True)
WEBHOOK_DLQ_QUEUE = RabbitQueue('webhooks.dlq', durable=True)

WEBHOOK_SEND_TOPIC = 'webhooks.send'
PAYMENTS_NEW_TOPIC = 'payments.new'


def get_broker() -> RabbitBroker:
    return RabbitBroker(get_settings().rabbitmq_url)
