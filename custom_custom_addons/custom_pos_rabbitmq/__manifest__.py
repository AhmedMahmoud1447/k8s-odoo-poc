{
    'name': 'Custom POS RabbitMQ Integration',
    'version': '17.0.1.0.0',
    'category': 'Point of Sale',
    'summary': 'Sends POS orders to RabbitMQ upon validation',
    'depends': ['point_of_sale'],
    'external_dependencies': {'python': ['pika']},
    'data': [],
    'application': True,
    'installable': True,
    'auto_install': False,
}