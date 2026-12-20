// A displayed step belongs to one WeCom user and one immutable Orca prompt.
// A grouped question is sent to Orca once, after its last step has been answered.
import { buildAskCard, buildVoteCard, cardChoices, fitsAskCard, newTaskId, numberedChoices } from './cards.mjs';

const SCOPE = {
  allow_once: '允许一次', reject_once: '拒绝一次',
  allow_always: '始终允许', reject_always: '始终拒绝',
};

function optionLabel(option) {
  const scope = option.sessionOnly ? '仅本会话' : SCOPE[option.intent];
  return scope && !option.label.includes(scope) ? option.label + '（' + scope + '）' : option.label;
}

// Keep multi-line snippets and invisible direction changes distinguishable on a phone.
function visible(text) {
  return text.replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f\u200b\u200e\u200f\u202a-\u202e\u2066-\u2069]/gu,
    (c) => '\\u' + c.charCodeAt(0).toString(16).padStart(4, '0'));
}

export function promptStep(shown, answers = []) {
  const approval = shown.kind === 'approval';
  const q = approval ? shown : shown.questions[answers.length];
  const taskId = newTaskId('orca');
  const code = taskId.slice(-8);
  const labels = q.options.map((o) => visible(optionLabel(o)));
  const multi = q.multiSelect === true;
  const count = labels.length;
  const vote = multi || count > 6;
  const position = shown.questions?.length > 1 ? ' ' + (answers.length + 1) + '/' + shown.questions.length : '';
  const title = 'Orca · ' + (approval ? '操作审批' : multi ? '多选' : '提问') + position;
  const lines = [visible(q.question)];
  const notes = [];
  if (count) {
    lines.push('');
    q.options.forEach((o, i) => {
      lines.push((i + 1) + '. ' + labels[i]);
      if (o.description) lines.push(visible(o.description));
      if (o.preview) lines.push(visible(o.preview));
    });
    const verb = approval ? '审批' : '回答';
    notes.push(verb + ' ' + code + ' ' + (multi && count > 1 ? '1,2' : '1') +
      (multi ? '（可选多项，序号用逗号分隔）' : '（将数字换成所选序号）'));
  }
  if (approval && shown.declineFeedback && q.options.some((o) => o.intent === 'reject_once')) {
    notes.push('拒绝 ' + code + ' 原因（拒绝本次并附上说明）');
  }
  if (q.freeTextQuestionId) {
    const input = q.freeTextInput;
    if (input?.placeholder) lines.push(visible(input.placeholder));
    if (input?.initialValue) lines.push('初始值\n' + visible(input.initialValue));
    notes.push('填写 ' + code + ' 你的答案');
    if (!input?.typedValue) notes.push('附件 ' + code + '（引用文件或图片，最多 10 个）');
    if (multi && count) notes.push('回答 ' + code + ' 1 + 其他内容（同时选择并补充）');
    if (input?.allowEmpty) notes.push('留空 ' + code);
  }
  if (q.skippable) notes.push('跳过 ' + code);
  if (answers.length) notes.push('重答 ' + code + '（从第一题重新选择）');
  const instructions = '私聊回复以下格式即可\n' + notes.join('\n');
  const compact = !vote && fitsAskCard(q.question, labels) &&
    !q.options.some((o) => o.preview || o.description) && !q.freeTextQuestionId &&
    !q.skippable && !shown.declineFeedback && !answers.length && visible(q.question) === q.question;
  const caption = '请先核对上方完整内容 · ' + code;
  const short = labels.every((s) => s.length <= (vote ? 11 : 10) && !/[\r\n]/.test(s)) &&
    new Set(labels).size === count;
  const params = { taskId, title: compact ? title + ' · ' + code : title,
    question: compact ? q.question : caption,
    options: short ? labels : labels.map((_, i) => '选项 ' + (i + 1)) };
  const card = !count || count > 20 ? null :
    vote ? buildVoteCard({ ...params, multi }) : buildAskCard(params);
  return {
    taskId, code, q, approval, vote, multi, count, card, compact,
    heading: title + ' · ' + code, detail: lines.join('\n'), instructions,
  };
}

export function promptCommand(text) {
  const m = /^\s*(审批|回答|填写|附件|拒绝|留空|跳过|重答)\s+([0-9a-f]{8})(?:[ \t\r\n]([\s\S]*))?$/i.exec(text);
  return m && { verb: m[1], code: m[2].toLowerCase(), value: m[3] ?? '' };
}

export function stepChoice(step, input) {
  const { approval, count, q, multi } = step;
  let indices, other;
  const attachments = input.attachments;
  if (input.body) {
    if (!step.card) return null;
    indices = cardChoices(input.body, input.eventKey, step);
    if (!indices) return null;
  } else {
    const { verb, code, value } = input;
    if (code !== step.code) return null;
    if (verb === '重答' && !approval && !value.trim()) return { restart: true };
    if (verb === '拒绝' && approval && q.declineFeedback && value.trim() && value.length <= 16384) {
      const declines = q.options.filter((o) => o.intent === 'reject_once');
      return declines.length === 1 ? { optionId: declines[0].id, feedback: value } : null;
    }
    if (verb === '跳过' && q.skippable && !value.trim()) return { questionId: q.id, optionIds: [] };
    if (verb === '留空' && q.freeTextQuestionId && q.freeTextInput?.allowEmpty && !value.trim()) {
      other = '';
      indices = [];
    } else if (verb === '附件' && attachments?.length && q.freeTextQuestionId && !q.freeTextInput?.typedValue) {
      if (value.trim()) other = value;
      indices = [];
    } else if (verb === '填写' && q.freeTextQuestionId && value.trim()) {
      other = value;
      indices = [];
    } else if (verb === (approval ? '审批' : '回答')) {
      const mix = multi && q.freeTextQuestionId && /^([\d,，、\s]+)\s\+\s([\s\S]+)$/.exec(value);
      indices = numberedChoices(mix ? mix[1] : value, count, multi);
      if (!indices || (mix && !mix[2].trim())) return null;
      if (mix) other = mix[2];
    } else return null;
  }
  if (approval) return { optionId: q.options[indices[0]].id };
  if (indices.length > 64 || (other !== undefined && Buffer.byteLength(other) > 65536)) return null;
  return { questionId: q.id, optionIds: indices.map((i) => q.options[i].id),
    ...(other !== undefined && { other }), ...(attachments && { attachments }) };
}
