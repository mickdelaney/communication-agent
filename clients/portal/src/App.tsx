import { useCallback, useEffect, useRef, useState, type FormEvent, type KeyboardEvent } from 'react'
import './App.css'

type Message = {
  id: string
  role: 'user' | 'assistant'
  text: string
  time: string
  pending?: boolean
}

type SupportTicket = {
  id: string
  customer_name: string
  subject: string
  description: string
  status: 'open' | 'cancelled'
  version: number
  customer_email: string
  created_at: string
}

type TicketDraft = Pick<SupportTicket, 'customer_name' | 'customer_email' | 'subject' | 'description'>

type ApiHealth = 'checking' | 'online' | 'offline'

const suggestions = [
  { icon: '✳', title: 'Write a customer update', prompt: 'Help me write a clear update for a customer.' },
  { icon: '⌁', title: 'Find the next step', prompt: 'Help me figure out the next step in this conversation.' },
  { icon: '↗', title: 'Summarise a thread', prompt: 'Summarise the key points and any open questions.' },
]

function makeId() {
  return crypto.randomUUID()
}

function currentTime() {
  return new Intl.DateTimeFormat(undefined, { hour: 'numeric', minute: '2-digit' }).format(new Date())
}

function App() {
  const [sessionId, setSessionId] = useState(() => localStorage.getItem('portal-session-id') || makeId())
  const [messages, setMessages] = useState<Message[]>([])
  const [draft, setDraft] = useState('')
  const [busy, setBusy] = useState(false)
  const [executionMode, setExecutionMode] = useState<'postgres' | 'dapr'>('postgres')
  const [apiHealth, setApiHealth] = useState<ApiHealth>('checking')
  const [error, setError] = useState('')
  const [tickets, setTickets] = useState<SupportTicket[]>([])
  const [selectedTicketId, setSelectedTicketId] = useState('')
  const [ticketError, setTicketError] = useState('')
  const [screen, setScreen] = useState<'conversations' | 'tickets'>('conversations')
  const [showTicketForm, setShowTicketForm] = useState(false)
  const [savingTicket, setSavingTicket] = useState(false)
  const [ticketDraft, setTicketDraft] = useState<TicketDraft>({ customer_name: '', customer_email: '', subject: '', description: '' })
  const endOfMessages = useRef<HTMLDivElement>(null)

  const loadTickets = useCallback(async () => {
    try {
      const response = await fetch('/api/support/tickets')
      if (!response.ok) throw new Error(`Could not load tickets (${response.status}).`)
      setTickets(await response.json() as SupportTicket[])
      setTicketError('')
    } catch (caught) {
      setTicketError(caught instanceof Error ? caught.message : 'Could not load tickets.')
    }
  }, [])

  useEffect(() => {
    localStorage.setItem('portal-session-id', sessionId)
  }, [sessionId])

  useEffect(() => {
    let cancelled = false
    fetch('/api/health')
      .then((response) => {
        if (!response.ok) throw new Error('API health check failed')
        if (!cancelled) setApiHealth('online')
      })
      .catch(() => {
        if (!cancelled) setApiHealth('offline')
      })
    return () => { cancelled = true }
  }, [])

  useEffect(() => {
    void loadTickets()
  }, [loadTickets])

  useEffect(() => {
    endOfMessages.current?.scrollIntoView({ behavior: 'smooth', block: 'end' })
  }, [messages])

  const startNewConversation = useCallback(() => {
    if (busy) return
    setSessionId(makeId())
    setMessages([])
    setError('')
    setDraft('')
  }, [busy])

  useEffect(() => {
    function handleShortcut(event: globalThis.KeyboardEvent) {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
        event.preventDefault()
        startNewConversation()
      }
    }
    window.addEventListener('keydown', handleShortcut)
    return () => window.removeEventListener('keydown', handleShortcut)
  }, [startNewConversation])

  async function sendMessage(text = draft) {
    const messageText = text.trim()
    if (!messageText || busy) return

    setDraft('')
    setError('')
    setBusy(true)
    const assistantId = makeId()
    setMessages((previous) => [
      ...previous,
      { id: makeId(), role: 'user', text: messageText, time: currentTime() },
      { id: assistantId, role: 'assistant', text: '', time: currentTime(), pending: true },
    ])

    try {
      const usePostgres = executionMode === 'postgres'
      const response = await fetch(usePostgres ? '/api/chat/process-manager' : '/api/chat', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          ...(usePostgres ? { 'Idempotency-Key': crypto.randomUUID() } : {}),
        },
        body: JSON.stringify({ sessionId, message: messageText, ticketId: selectedTicketId || null }),
      })
      if (!response.ok) {
        const detail = await response.json().catch(() => null)
        throw new Error(detail?.detail || `The API returned ${response.status}.`)
      }
      const started = await response.json() as {
        workflowId?: string
        processId?: string
        sessionId?: string
      }
      const executionId = usePostgres ? started.processId : started.workflowId
      if (!executionId) throw new Error('The API response did not include an execution ID.')
      if (started.sessionId && started.sessionId !== sessionId) setSessionId(started.sessionId)

      const deadline = Date.now() + 120_000
      while (Date.now() < deadline) {
        await new Promise((resolve) => window.setTimeout(resolve, 1200))
        const statusUrl = usePostgres
          ? `/api/agent-processes/${encodeURIComponent(executionId)}`
          : `/api/workflows/${encodeURIComponent(executionId)}`
        const statusResponse = await fetch(statusUrl)
        if (!statusResponse.ok) throw new Error(`Could not read workflow status (${statusResponse.status}).`)
        const status = await statusResponse.json() as {
          status: 'pending' | 'running' | 'completed' | 'failed'
          reply?: string
          error?: string
          lastError?: string
          state?: { reply?: string }
        }
        if (status.status === 'completed') {
          const reply = usePostgres ? status.state?.reply : status.reply
          setMessages((previous) => previous.map((item) => item.id === assistantId
            ? { ...item, text: reply || 'The agent completed without a reply.', time: currentTime(), pending: false }
            : item))
          void loadTickets()
          return
        }
        if (status.status === 'failed') {
          throw new Error(status.error || status.lastError || 'The agent run failed.')
        }
      }
      throw new Error('The agent is taking longer than expected. Check the workflow status and try again.')
    } catch (caught) {
      const message = caught instanceof Error ? caught.message : 'Something went wrong while contacting the agent.'
      setError(message)
      setMessages((previous) => previous.filter((item) => item.id !== assistantId))
    } finally {
      setBusy(false)
    }
  }

  async function createTicket(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    setSavingTicket(true)
    setTicketError('')
    try {
      const response = await fetch('/api/support/tickets', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Idempotency-Key': crypto.randomUUID(),
        },
        body: JSON.stringify(ticketDraft),
      })
      const ticket = await response.json() as SupportTicket & { detail?: string }
      if (!response.ok) throw new Error(ticket.detail || `Could not create ticket (${response.status}).`)
      setTickets((previous) => [ticket, ...previous.filter((item) => item.id !== ticket.id)])
      setSelectedTicketId(ticket.id)
      setTicketDraft({ customer_name: '', customer_email: '', subject: '', description: '' })
      setShowTicketForm(false)
    } catch (caught) {
      setTicketError(caught instanceof Error ? caught.message : 'Could not create ticket.')
    } finally {
      setSavingTicket(false)
    }
  }

  function onSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    void sendMessage()
  }

  function onComposerKeyDown(event: KeyboardEvent<HTMLTextAreaElement>) {
    if (event.key === 'Enter' && !event.shiftKey) {
      event.preventDefault()
      void sendMessage()
    }
  }

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <a className="brand" href="/" aria-label="Relay home">
          <span className="brand-mark" aria-hidden="true"><span /><span /><span /></span>
          <span className="brand-name">relay<span className="brand-period">.</span></span>
        </a>

        <button className="new-chat-button" onClick={startNewConversation} disabled={busy}>
          <span className="plus-icon" aria-hidden="true">＋</span>
          <span>New conversation</span>
          <span className="shortcut">⌘ K</span>
        </button>

        <div className="sidebar-section">
          <p className="sidebar-label">Workspace</p>
          <button className={`nav-item ${screen === 'conversations' ? 'active' : ''}`} onClick={() => setScreen('conversations')}><span className="nav-icon">◷</span> Conversations</button>
          <button className={`nav-item ${screen === 'tickets' ? 'active' : ''}`} onClick={() => setScreen('tickets')}><span className="nav-icon">⌘</span> Support desk</button>
        </div>

        <div className="sidebar-section tickets-section">
          <p className="sidebar-label">Support tickets</p>
          {ticketError
            ? <p className="ticket-list-message">{ticketError}</p>
            : tickets.length > 0
              ? tickets.slice(0, 6).map((ticket) => (
                <button
                  className={`ticket-item ${selectedTicketId === ticket.id ? 'selected' : ''}`}
                  key={ticket.id}
                  onClick={() => setSelectedTicketId(ticket.id)}
                  title={ticket.subject}
                >
                  <span className={`ticket-status ${ticket.status}`} />
                  <span className="ticket-item-copy">
                    <strong>{ticket.subject}</strong>
                    <small>{ticket.status} · v{ticket.version}</small>
                  </span>
                </button>
              ))
              : <p className="ticket-list-message">No tickets yet. Ask Relay to submit one.</p>}
        </div>

        <div className="sidebar-section recent-section">
          <p className="sidebar-label">Recent</p>
          {messages.length > 0
            ? <button className="recent-item"><span className="recent-dot" />{messages.find((message) => message.role === 'user')?.text || 'New conversation'}</button>
            : <p className="empty-recent">Your conversations will show up here.</p>}
        </div>

        <div className="sidebar-bottom">
          <div className="environment-card">
            <span className="environment-icon">⌘</span>
            <span className="environment-copy"><strong>Development</strong><small>Local workspace</small></span>
            <span className="environment-menu">···</span>
          </div>
          <div className="profile-row">
            <span className="avatar user-avatar">M</span>
            <span className="profile-name">Mick Delaney</span>
            <span className="profile-menu">···</span>
          </div>
        </div>
      </aside>

      <main className="main-panel">
        <header className="topbar">
          <div className="breadcrumb"><span>Workspace</span><span className="crumb-slash">/</span><strong>{tickets.find((ticket) => ticket.id === selectedTicketId)?.subject || 'Conversations'}</strong></div>
          <div className="topbar-actions">
            <span className={`connection-status ${apiHealth}`}><span className="status-dot" />API {apiHealth === 'checking' ? 'checking' : apiHealth}</span>
            <button className="icon-button help-button" aria-label="Help">?</button>
          </div>
        </header>

        {screen === 'tickets' ? (
          <section className="support-desk">
            <div className="desk-heading">
              <div><p className="eyebrow">CUSTOMER SUPPORT</p><h1>Support tickets</h1><p>Review incoming requests and create a ticket for a customer.</p></div>
              <button className="primary-button" onClick={() => { setTicketError(''); setShowTicketForm(true) }}>＋ New ticket</button>
            </div>
            {ticketError && <div className="ticket-alert" role="alert">{ticketError}<button onClick={() => setTicketError('')} aria-label="Dismiss error">×</button></div>}
            <div className="desk-layout">
              <div className="ticket-table-wrap">
                <div className="ticket-table-heading"><strong>All tickets</strong><button onClick={() => void loadTickets()}>↻ Refresh</button></div>
                {tickets.length ? <div className="ticket-table">
                  {tickets.map((ticket) => <button className={`ticket-row ${selectedTicketId === ticket.id ? 'selected' : ''}`} key={ticket.id} onClick={() => setSelectedTicketId(ticket.id)}>
                    <span className={`ticket-status ${ticket.status}`} />
                    <span className="ticket-row-main"><strong>{ticket.subject}</strong><small>{ticket.customer_name} · {ticket.customer_email}</small></span>
                    <span className={`ticket-badge ${ticket.status}`}>{ticket.status}</span>
                  </button>)}
                </div> : <div className="desk-empty"><strong>No support tickets yet</strong><p>Create the first ticket to start the support workflow.</p><button className="primary-button" onClick={() => setShowTicketForm(true)}>Create ticket</button></div>}
              </div>
              <aside className="ticket-detail">
                {tickets.find((ticket) => ticket.id === selectedTicketId) ? (() => {
                  const ticket = tickets.find((item) => item.id === selectedTicketId)!
                  return <><div className="detail-topline"><span className={`ticket-badge ${ticket.status}`}>{ticket.status}</span><span>Version {ticket.version}</span></div><h2>{ticket.subject}</h2><p className="detail-customer">{ticket.customer_name}<br />{ticket.customer_email}</p><div className="detail-divider" /><p className="detail-description">{ticket.description}</p><small className="detail-date">Submitted {new Date(ticket.created_at).toLocaleString()}</small><button className="secondary-button" onClick={() => { setScreen('conversations'); setMessages([]) }}>Discuss with Relay <span>↗</span></button></>
                })() : <div className="detail-placeholder"><span>⌑</span><strong>Select a ticket</strong><p>Ticket details will appear here.</p></div>}
              </aside>
            </div>
          </section>
        ) : <>
        <div className={`conversation-view ${messages.length === 0 ? 'is-empty' : ''}`}>
          {messages.length === 0 ? (
            <section className="welcome-panel">
              <div className="welcome-orbit" aria-hidden="true">
                <div className="orbit orbit-one" /><div className="orbit orbit-two" />
                <div className="orbit-core"><span className="brand-mark large"><span /><span /><span /></span></div>
                <span className="orbit-spark spark-one">✳</span><span className="orbit-spark spark-two">✦</span>
              </div>
              <p className="eyebrow">YOUR COMMUNICATION COPILOT</p>
              <h1>Good work starts<br />with a <em>conversation.</em></h1>
              <p className="welcome-description">Bring a tricky message, a thread to untangle, or just a first thought. We’ll work it out together.</p>
              <div className="suggestion-grid">
                {suggestions.map((suggestion) => (
                  <button className="suggestion-card" key={suggestion.title} onClick={() => void sendMessage(suggestion.prompt)} disabled={busy}>
                    <span className="suggestion-icon">{suggestion.icon}</span>
                    <span>{suggestion.title}</span>
                    <span className="suggestion-arrow">↗</span>
                  </button>
                ))}
              </div>
            </section>
          ) : (
            <section className="message-list" aria-live="polite" aria-label="Conversation">
              {messages.map((message) => (
                <article className={`message-row ${message.role}`} key={message.id}>
                  {message.role === 'assistant'
                    ? <span className="avatar assistant-avatar"><span className="brand-mark mini"><span /><span /><span /></span></span>
                    : <span className="avatar user-avatar">M</span>}
                  <div className="message-content">
                    <div className="message-meta"><strong>{message.role === 'assistant' ? 'Relay' : 'You'}</strong><time>{message.time}</time></div>
                    {message.pending
                      ? <div className="thinking"><span /><span /><span /><small>Thinking through it</small></div>
                      : <p className="message-text">{message.text}</p>}
                  </div>
                </article>
              ))}
              <div ref={endOfMessages} />
            </section>
          )}
        </div>

        <div className="composer-wrap">
          {error && <div className="error-banner" role="alert"><span>!</span><p><strong>Couldn’t complete that message.</strong> {error}</p><button onClick={() => setError('')} aria-label="Dismiss error">×</button></div>}
          <form className="composer" onSubmit={onSubmit}>
            <textarea
              aria-label="Message Relay"
              placeholder="Message Relay…"
              value={draft}
              onChange={(event) => setDraft(event.target.value)}
              onKeyDown={onComposerKeyDown}
              rows={2}
              disabled={busy}
            />
            <div className="composer-footer">
              <div className="composer-hints">
                <button type="button" className="composer-tool" title="Attach a file" disabled>＋</button>
                <label className="execution-mode-label">Runner
                  <select
                    aria-label="Execution adapter"
                    value={executionMode}
                    onChange={(event) => setExecutionMode(event.target.value as 'postgres' | 'dapr')}
                    disabled={busy}
                  >
                    <option value="postgres">PostgreSQL process manager</option>
                    <option value="dapr">Dapr Workflow</option>
                  </select>
                </label>
                {selectedTicketId
                  ? <span className="selected-ticket-hint">Ticket context selected <button type="button" onClick={() => setSelectedTicketId('')} aria-label="Clear selected ticket">×</button></span>
                  : <span>Responses are generated by an AI agent</span>}
              </div>
              <div className="send-area"><span className="enter-hint">Enter to send</span><button className="send-button" type="submit" aria-label="Send message" disabled={busy || !draft.trim()}><span>↑</span></button></div>
            </div>
          </form>
          <p className="privacy-note"><span>◇</span> Conversation requests go through your local development API.</p>
        </div>
        </>}
      </main>
      {showTicketForm && <div className="modal-backdrop" role="presentation" onMouseDown={(event) => { if (event.target === event.currentTarget) setShowTicketForm(false) }}>
        <section className="ticket-modal" role="dialog" aria-modal="true" aria-labelledby="ticket-form-title">
          <div className="modal-heading"><div><p className="eyebrow">SUPPORT DESK</p><h2 id="ticket-form-title">Create a ticket</h2></div><button onClick={() => setShowTicketForm(false)} aria-label="Close form">×</button></div>
          <p className="modal-description">Capture the customer’s issue. You can work through it with Relay after submitting.</p>
          <form className="ticket-form" onSubmit={(event) => void createTicket(event)}>
            <label>Customer name<input required maxLength={120} value={ticketDraft.customer_name} onChange={(event) => setTicketDraft({ ...ticketDraft, customer_name: event.target.value })} /></label>
            <label>Customer email<input required type="email" value={ticketDraft.customer_email} onChange={(event) => setTicketDraft({ ...ticketDraft, customer_email: event.target.value })} /></label>
            <label>Subject<input required maxLength={240} value={ticketDraft.subject} onChange={(event) => setTicketDraft({ ...ticketDraft, subject: event.target.value })} /></label>
            <label>Description<textarea required maxLength={20000} rows={5} value={ticketDraft.description} onChange={(event) => setTicketDraft({ ...ticketDraft, description: event.target.value })} /></label>
            {ticketError && <p className="form-error" role="alert">{ticketError}</p>}
            <div className="form-actions"><button type="button" className="secondary-button" onClick={() => setShowTicketForm(false)}>Cancel</button><button className="primary-button" type="submit" disabled={savingTicket}>{savingTicket ? 'Creating…' : 'Create ticket'}</button></div>
          </form>
        </section>
      </div>}
    </div>
  )
}

export default App
