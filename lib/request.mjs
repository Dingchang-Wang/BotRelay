export function buildDispatchPayload(item, history = []) {
  return {
    request_id: item.request_id,
    connection_id: item.connection_id,
    bot_label: item.bot_label,
    chat_key: item.chat_key,
    chat_type: item.chat_type,
    sender_id: item.sender_id,
    sender_name: item.sender_name,
    msgtype: item.msgtype || 'text',
    text: item.text,
    received_at: item.received_at,
    history: Array.isArray(history) ? history : [],
    attachments: Array.isArray(item.attachments) ? item.attachments : [],
    context: Array.isArray(item.context) ? item.context : [],
  };
}
