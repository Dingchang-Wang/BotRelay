// 企业微信模板卡片（template_card）构造：提问按钮卡、已解决卡、处理中 Stop 卡。
// 字段参考官方 @wecom/aibot-node-sdk TemplateCard 类型。

import { randomBytes } from 'node:crypto';

export function newTaskId(prefix = 'task') {
  return `${prefix}_${randomBytes(8).toString('hex')}`;
}

// Buttons must show the whole choice. Use a numbered text message for long or ambiguous labels.
export function fitsAskCard(question, options) {
  return question.length <= 112 && options.length >= 1 && options.length <= 6 &&
    new Set(options).size === options.length &&
    options.every((label) => label.trim() && label.length <= 10 && !/[\r\n]/.test(label));
}

/** 提问卡片：button_interaction，最多 6 个按钮。 */
export function buildAskCard({ taskId, question, options, title = '需要你确认' }) {
  const buttons = options.slice(0, 6).map((label, index) => ({
    text: String(label).slice(0, 10) || `选项 ${index + 1}`,
    style: index === 0 ? 1 : 2,
    key: `opt_${index}`,
  }));
  return {
    card_type: 'button_interaction',
    task_id: taskId,
    ...(question.length <= 30
      ? { main_title: { title, desc: question } }
      : { main_title: { title }, sub_title_text: question.slice(0, 112) }),
    button_list: buttons,
  };
}

/** 已解决/过期/无权限提示卡（text_notice）。 */
export function buildResultCard({ taskId, title, desc, color = 0 }) {
  const card = {
    card_type: 'text_notice',
    task_id: taskId,
    main_title: { title: String(title).slice(0, 26), desc: desc ? String(desc).slice(0, 112) : '' },
  };
  if (color) card.main_title.desc_color = color;
  return card;
}

/** 企微没有普通消息的事后改卡接口，卡片用固定操作名称，状态由流式消息显示。 */
export function buildStopCard({ taskId, name = 'Orca Bot' }) {
  return {
    card_type: 'button_interaction',
    task_id: taskId,
    main_title: { title: '任务操作', desc: Array.from(String(name)).slice(0, 20).join('') },
    sub_title_text: '排队时可取消，执行中仅停止接收回复。',
    button_list: [{ text: '取消或停止接收', style: 2, key: 'stop' }],
  };
}

/** 投票卡只发送局部序号。真正的 Orca 选项 ID 保留在本机。 */
export function buildVoteCard({ taskId, title = '请选择', question, options, multi = true }) {
  if (!options.length || options.length > 20) throw new RangeError('选择卡支持 1 至 20 个选项');
  return {
    card_type: 'vote_interaction', task_id: taskId,
    main_title: { title, desc: question },
    checkbox: {
      question_key: 'choices', mode: multi ? 1 : 0,
      option_list: options.map((text, i) => ({ id: 'opt_' + i, text })),
    },
    submit_button: { text: '提交', key: 'submit' },
  };
}

// Some clients send just the submit event. Never assume a missing list means the
// first choice, "all" or "skip". In that case the same task accepts numbered text.
export function cardChoices(body, eventKey, { count, vote = false, multi = false }) {
  let ids;
  if (!vote) {
    ids = [eventKey];
  } else {
    if (eventKey !== 'submit') return null;
    const event = body?.event?.template_card_event ?? body?.template_card_event ?? body?.event;
    const raw = event?.selected_items ?? event?.selected_item ?? body?.event?.selected_items ?? body?.selected_items;
    const value = raw?.selected_item ?? raw;
    const list = Array.isArray(value) ? value : [value];
    if (list.length !== 1 || list[0]?.question_key !== 'choices') return null;
    const values = list[0].option_ids ?? list[0].option_id;
    const selected = values?.option_id ?? values;
    ids = Array.isArray(selected) ? selected : [selected];
  }
  if (!ids.length || ids.length > count || (!multi && ids.length !== 1) || new Set(ids).size !== ids.length) return null;
  const indices = [];
  for (const id of ids) {
    if (typeof id !== 'string' || !/^opt_(0|[1-9]\d?)$/.test(id)) return null;
    const index = Number(id.slice(4));
    if (index >= count) return null;
    indices.push(index);
  }
  return indices;
}

export function numberedChoices(text, count, multi = false) {
  const raw = String(text ?? '').trim();
  if (!/^\d+(?:(?:\s*[,，、]\s*|\s+)\d+)*$/.test(raw)) return null;
  const indices = raw.split(/[\s,，、]+/).map((s) => Number(s) - 1);
  if ((!multi && indices.length !== 1) || indices.some((i) => i < 0 || i >= count) ||
      new Set(indices).size !== indices.length) return null;
  return indices;
}
