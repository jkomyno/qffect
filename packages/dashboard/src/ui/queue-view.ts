import type { DashboardQueueGroup } from '../domain'

export const queueNamesFromGroupsAndPaused = (
  groups: readonly DashboardQueueGroup[],
  pausedQueues: readonly string[],
): readonly string[] =>
  [...new Set([...groups.map((group) => group.queueName), ...pausedQueues])].toSorted((left, right) =>
    left.localeCompare(right),
  )

export const drainedPausedQueues = (
  groups: readonly DashboardQueueGroup[],
  pausedQueues: readonly string[],
): readonly string[] => {
  const groupedQueues = new Set(groups.map((group) => group.queueName))
  return pausedQueues.filter((queueName) => !groupedQueues.has(queueName))
}
