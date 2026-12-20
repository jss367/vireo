interface SpeciesRule {
  field?: string
  op?: string
  value?: string | number | boolean | (number | string)[] | null
  workspace_id?: number
  mode?: string
  rules?: SpeciesRule[]
}

interface SpeciesScope {
  folder_id?: number | null
  collection_id?: number | null
  year?: string
  rules?: {mode: string; rules: SpeciesRule[]} | null
  visual?: {prompt?: string; strength?: string; type?: string} | null
  description?: string
  label?: string
}

interface SpeciesNode {
  id: string
  label: string
  scientific: string | null
  rank: string
  op: 'exact' | 'under' | 'only' | 'unassigned'
  aliases: string[]
  parent: string | null
  count: number
  visible: boolean
  leaves: number
  tree_parent: string | null
}

interface SpeciesView {
  workspace_id: number
  workspace: string
  choice: Pick<SpeciesNode, 'id' | 'label' | 'op'> | null
  base: SpeciesScope
}

interface SpeciesFacet {
  nodes: SpeciesNode[]
  workspace_id: number
  workspace: string
  total: number
}

interface Window {
  VireoSpeciesNavigation: {
    leaveView(): void
    selection(): SpeciesView | null
    rule(): SpeciesRule | null
    mount(scope: () => SpeciesScope, change: () => void): void
    refresh(force?: boolean): void
    verify(): Promise<void>
  }
}
