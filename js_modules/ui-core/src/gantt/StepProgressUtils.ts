import {IStepMetadata, IStepProgress} from '../runs/RunMetadataProvider';

export function getStepProgressItems(step?: IStepMetadata): IStepProgress[] {
  if (!step?.progress) {
    return [];
  }
  return Object.values(step.progress);
}

export function getProgressPercent(
  progress: Pick<IStepProgress, 'completed' | 'total'>,
): number | null {
  if (progress.total == null || progress.total <= 0) {
    return null;
  }
  return Math.max(0, Math.min(100, Math.round((progress.completed / progress.total) * 100)));
}

export function formatProgressCount(value: number): string {
  if (Number.isInteger(value)) {
    return String(value);
  }
  return Number(value.toFixed(2)).toString();
}

export function formatProgressCounts(
  progress: Pick<IStepProgress, 'completed' | 'total' | 'unit'>,
): string {
  const unitSuffix = progress.unit ? ` ${progress.unit}` : '';
  if (progress.total != null && progress.total > 0) {
    return `${formatProgressCount(progress.completed)}/${formatProgressCount(progress.total)}${unitSuffix}`;
  }
  return `${formatProgressCount(progress.completed)}${unitSuffix}`;
}

export function formatProgressSummary(
  progress: Pick<IStepProgress, 'completed' | 'total' | 'unit' | 'description'>,
): string {
  const pct = getProgressPercent(progress);
  const counts = formatProgressCounts(progress);
  const parts: string[] = [];
  if (pct !== null) {
    parts.push(`${pct}%`);
  }
  parts.push(counts);
  if (progress.description) {
    parts.push(progress.description);
  }
  return parts.join(' · ');
}

export function formatProgressTooltip(stepName: string, items: IStepProgress[]): string {
  if (items.length === 0) {
    return stepName;
  }
  const singleItem = items.length === 1 ? items[0] : undefined;
  if (singleItem && !singleItem.label) {
    return `${stepName} — ${formatProgressSummary(singleItem)}`;
  }
  const barSummaries = items.map((item) => {
    const pct = getProgressPercent(item);
    const metric = pct !== null ? `${pct}%` : formatProgressCounts(item);
    const name = item.label ?? 'progress';
    return `${name}: ${metric}`;
  });
  return `${stepName} — ${barSummaries.join(', ')}`;
}
