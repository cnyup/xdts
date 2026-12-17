import { create } from 'zustand'

type Filter = 'all' | 'loop' | 'ddl'
export const useTopology = create<{ filter: Filter; select: (filter: Filter) => void }>(set => ({
  filter: 'all',
  select: filter => set({ filter }),
}))
