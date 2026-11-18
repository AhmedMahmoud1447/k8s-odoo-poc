FROM odoo:17.0
USER root
RUN pip install pika

COPY ./custom_custom_addons/ /mnt/extra-addons/

USER odoo