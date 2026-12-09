export interface ToastAction {
    label: string
    run: () => void
}

export interface Toast {
    id: number
    message: string
    tone: 'neutral' | 'warning'
    // action is a button next to the message, such as one that opens more details
    action?: ToastAction
}

export interface NotifyOptions {
    action?: ToastAction
    // persistent keeps the toast until the user dismisses it, for one that offers an action or tells of something that stays true
    persistent?: boolean
}

let nextId = 1

// Toasts report the outcome of actions, and dismiss themselves unless they're persistent
export const toasts = $state<Toast[]>([])

export function dismissToast(id: number) {
    const i = toasts.findIndex((t) => t.id === id)
    if (i >= 0) {
        toasts.splice(i, 1)
    }
}

// notify shows a toast, and returns its ID for dismissing it
export function notify(message: string, tone: Toast['tone'] = 'neutral', opts: NotifyOptions = {}): number {
    const id = nextId++
    toasts.push({ id, message, tone, action: opts.action })
    if (!opts.persistent) {
        setTimeout(() => dismissToast(id), 6000)
    }
    return id
}
