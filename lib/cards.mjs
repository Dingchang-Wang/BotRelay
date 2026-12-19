// 企业微信模板卡片（template_card）构造：提问按钮卡、已解决卡、处理中 Stop 卡。
// 字段参考官方 @wecom/aibot-node-sdk TemplateCard 类型。

import { randomBytes } from 'node:crypto';

export function newTaskId(prefix = 'task') {
  return `${prefix}_${randomBytes(8).toString('hex')}`;
}

/** 提问卡片：button_interaction，最多 6 个按钮。 */
export function buildAskCard({ taskId, question, options }) {
  const buttons = options.slice(0, 6).map((label, index) => ({
    text: String(label).slice(0, 10) || `选项 ${index + 1}`,
    style: index === 0 ? 1 : 2,
    key: `opt_${index}`,
  }));
  return {
    card_type: 'button_interaction',
    task_id: taskId,
    main_title: { title: '需要你确认', desc: String(question).slice(0, 120) },
    sub_title_text: String(question).slice(0, 112),
    button_list: buttons,
  };
}

/** 已解决/过期/无权限提示卡（text_notice）。 */
export function buildResultCard({ taskId, title, desc, color = 0 }) {
  const card = {
    card_type: 'text_notice',
    task_id: taskId,
    main_title: { title: String(title).slice(0, 26), desc: desc ? String(desc).slice(0, 30) : '' },
    sub_title_text: desc ? String(desc).slice(0, 112) : '',
  };
  if (color) card.main_title.desc_color = color;
  return card;
}

/** 处理中 Stop 卡片：与流式消息组合（stream_with_template_card）或单独发送。 */
export function buildStopCard({ taskId, name = 'Orca Bot' }) {
  return {
    card_type: 'button_interaction',
    task_id: taskId,
    main_title: { title: '正在处理', desc: `由 ${String(name).slice(0, 20)} 处理中` },
    sub_title_text: '如果需要中止本次任务，可以点击「停止」。',
    button_list: [{ text: '停止', style: 2, key: 'stop' }],
  };
}
