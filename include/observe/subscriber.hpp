/**
 * @author Matthew Guidry (mguid65)
 * @date 2025-10-04
 */

#ifndef MGUID65_OBSERVE_SUBSCRIBER_HPP
#define MGUID65_OBSERVE_SUBSCRIBER_HPP

#include <functional>
#include <future>
#include <iostream>
#include <mutex>
#include <optional>
#include <queue>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <variant>

#include "observe/common.hpp"

namespace observe {
template <typename SelfType, typename Event>
struct SubscriberCommon;

/**
 * @brief Common functionality for subscribers (CRTP).
 *
 * Manages registration with dispatchers and storage of per-event handlers.
 * The final type should derive as:
 *
 * @code
 * class MySub : public SubscriberCommon<MySub, EventBase<A,B,C>> { ... };
 * @endcode
 *
 * @tparam SelfType  The final derived subscriber class (CRTP).
 * @tparam Event     A class template taking `EventTypes...` (e.g., @ref EventBase).
 * @tparam EventTypes The concrete event alternatives.
 */
template <typename SelfType, template <typename...> typename Event, typename... EventTypes>
struct SubscriberCommon<SelfType, Event<EventTypes...>> {
  using EventType = Event<EventTypes...>;
  using DispatcherType = Dispatcher<EventType>;
  using HandlerType = std::variant<std::function<void(SelfType*, const std::string&, const NilEvent&)>,
                                   std::function<void(SelfType*, const std::string&, const SentinelEvent&)>,
                                   std::function<void(SelfType*, const std::string&, const GenericEvent&)>,
                                   std::function<void(SelfType*, const std::string&, const EventTypes&)>...>;

  /**
   * @brief Union of callable handler signatures, one for each event alternative.
   *
   * Each handler receives:
   *  - pointer to the subscriber (`SelfType*`),
   *  - the publisher's name (`const std::string&`),
   *  - the concrete event (`const Ev&`).
   */
  explicit SubscriberCommon(std::string name) : m_name(std::move(name)) {}

  /**
   * @brief Register or overwrite a handler for a given event tag.
   *
   * @tparam TEventTag A tag convertible to `std::string` (e.g., `std::string`, `std::string_view`).
   * @param event_tag  The event tag key (typically `EventTag<...>::tag()`).
   * @param handler    The callable to invoke when such an event is processed.
   *
   * @note Overwrites an existing handler if present (warns to `std::cerr`).
   */
  template <typename TEventTag>
  void register_event_handler(TEventTag&& event_tag, const HandlerType& handler) {
    auto lock = std::unique_lock(m_handlers_mutex);
    if (m_ev_handlers.contains(event_tag)) {
      std::cerr << "WARNING: Overwriting existing handler for event: " << event_tag << std::endl;
    }

    m_ev_handlers[std::forward<TEventTag>(event_tag)] = handler;
  }

  /**
   * @brief The subscriber’s name.
   * @return Const reference to the name string.
   */
  [[nodiscard]] const std::string& name() const { return m_name; }

  /**
   * @brief Register this subscriber for (publisher,event) and associate a handler.
   *
   * Calls the dispatcher's registration method and stores the provided handler
   * locally so `process_event` can invoke it later.
   *
   * @param disp            Dispatcher to register with.
   * @param publisher_name  Name of the publisher to subscribe to.
   * @param event           Event tag string to subscribe to.
   * @param handler         Handler variant to call when the event is processed.
   */
  void register_subscriber_event(DispatcherType& disp, const std::string& publisher_name, const std::string& event,
                                 const HandlerType& handler) {
    auto lock = std::scoped_lock(m_worker_mutex);
    find_or_emplace(disp).register_subscriber(static_cast<SelfType*>(this), publisher_name, event);
    register_event_handler(event, handler);
  }

protected:
  /**
   * @brief Look up a handler for the given tag, if present.
   * @param ev_tag The event tag.
   * @return `std::optional<HandlerType>` with a copy of the handler if found.
   */
  std::optional<HandlerType> try_get_handler(const std::string& ev_tag) const {
    auto lock = std::shared_lock(m_handlers_mutex);
    if (auto it = m_ev_handlers.find(ev_tag); it != m_ev_handlers.end()) return it->second;
    return std::nullopt;
  }

  std::string m_name;
  mutable std::shared_mutex m_handlers_mutex;
  std::mutex m_worker_mutex;
  std::unordered_map<std::string, HandlerType> m_ev_handlers;
  std::vector<std::reference_wrapper<DispatcherType>> m_dispatchers{};
  std::queue<std::tuple<std::string, EventBase<EventTypes...>, std::optional<std::promise<void>>>> m_events;

private:
  /**
   * @brief Add @p disp to the internal list if missing and return a reference to it.
   *
   * @param disp Dispatcher to find or insert.
   * @return Reference to the managed dispatcher.
   */
  [[nodiscard]] DispatcherType& find_or_emplace(DispatcherType& disp) {
    if (auto iter = std::ranges::find(m_dispatchers, disp, [](auto ref) -> auto& { return ref.get(); });
        iter != m_dispatchers.end()) {
      return iter->get();
    }

    return m_dispatchers.emplace_back(disp).get();
  }
};

template <typename Event>
class SubscriberSyncBase;

/**
 * @brief Synchronous subscriber base: accepts events into a queue, processed by caller.
 *
 * Call @ref process_events periodically to drain the queue on the caller’s thread.
 *
 * @tparam Event      A class template taking `EventTypes...` (e.g., @ref EventBase).
 * @tparam EventTypes The concrete event alternatives.
 */
template <template <typename...> typename Event, typename... EventTypes>
class SubscriberSyncBase<Event<EventTypes...>>
    : public SubscriberCommon<SubscriberSyncBase<Event<EventTypes...>>, Event<EventTypes...>> {
public:
  using CommonType = SubscriberCommon<SubscriberSyncBase<Event<EventTypes...>>, Event<EventTypes...>>;
  using HandlerType = typename CommonType::HandlerType;

  /**
   * @brief Construct a synchronous subscriber with a name.
   * @param name Subscriber identifier.
   */
  explicit SubscriberSyncBase(std::string name) : CommonType(std::move(name)) {}

  /**
   * @brief Accept an event by enqueuing it for later processing.
   *
   * @param publisher_name Source publisher’s name.
   * @param ev             The event to enqueue.
   * @param opt_promise    Optional promise to fulfill after processing.
   */
  virtual void accept(const std::string& publisher_name, const EventBase<EventTypes...>& ev,
                      std::optional<std::promise<void>> opt_promise = std::nullopt) {
    auto lock = std::scoped_lock(this->m_worker_mutex);
    this->m_events.emplace(publisher_name, ev, std::move(opt_promise));
  }

  /**
   * @brief Process all queued events on the caller’s thread.
   *
   * Invokes the appropriate registered handler for each event. If an event
   * includes a promise, it is set once handling completes.
   */
  virtual void process_events() {
    auto lock = std::unique_lock(this->m_worker_mutex);
    while (!this->m_events.empty()) {
      auto [publisher_name, ev, opt_promise] = std::move(this->m_events.front());
      this->m_events.pop();

      lock.unlock();
      this->process_event(publisher_name, ev);
      if (opt_promise.has_value()) { opt_promise.value().set_value(); }
      lock.lock();
    }
  }

  virtual ~SubscriberSyncBase() = default;

protected:
  /**
   * @brief Dispatch a single event to its registered handler.
   *
   * @param publisher_name Source publisher’s name.
   * @param ev             The event to handle.
   *
   * Logs a warning if no handler is registered for the event’s tag.
   */
  virtual void process_event(const std::string& publisher_name, const EventBase<EventTypes...>& ev) {
    auto handler_copy = HandlerType();
    {
      auto lock = std::shared_lock(this->m_handlers_mutex);
      auto it = this->m_ev_handlers.find(ev.tag());
      if (it == this->m_ev_handlers.end()) {
        std::cerr << std::format("No handler for event '{}' on subscriber '{}'", ev.tag(), this->m_name) << '\n';
        return;
      }
      handler_copy = it->second;
    }

    using This = SubscriberSyncBase<Event<EventTypes...>>;

    std::visit(
        [this, &publisher_name, &handler_copy]<typename ConcreteEvent>(const ConcreteEvent& real_ev) {
          using EvT = std::decay_t<ConcreteEvent>;

          auto& fn = std::get<std::function<void(This*, const std::string&, const EvT&)>>(handler_copy);
          fn(this, publisher_name, real_ev);
        },
        ev.event_data());
  }
};

template <typename Event>
class SubscriberAsyncBase;

/**
 * @brief Asynchronous subscriber base: processes events on an internal worker thread.
 *
 * Incoming events are enqueued from acceptors and processed by a background
 * `std::jthread`. Use @ref start and @ref stop to control the worker lifecycle.
 *
 * @tparam Event      A class template taking `EventTypes...` (e.g., @ref EventBase).
 * @tparam EventTypes The concrete event alternatives.
 */
template <template <typename...> typename Event, typename... EventTypes>
class SubscriberAsyncBase<Event<EventTypes...>>
    : public SubscriberCommon<SubscriberAsyncBase<Event<EventTypes...>>, Event<EventTypes...>> {
public:
  using CommonType = SubscriberCommon<SubscriberAsyncBase, Event<EventTypes...>>;

  using HandlerType = typename CommonType::HandlerType;

  /**
   * @brief Construct an asynchronous subscriber.
   *
   * @param name   Subscriber name.
   * @param launch Whether to start the worker thread immediately (@ref LaunchType::now)
   *               or later via @ref start().
   */
  explicit SubscriberAsyncBase(std::string name, LaunchType launch = LaunchType::now) : CommonType(std::move(name)) {
    if (launch == LaunchType::now) start();
  }

  /**
   * @brief Accept an event by enqueuing it and notifying the worker thread.
   *
   * @param publisher_name Source publisher’s name.
   * @param ev             The event to enqueue.
   * @param opt_promise    Optional promise to fulfill after processing.
   */
  void accept(const std::string& publisher_name, const EventBase<EventTypes...>& ev,
              std::optional<std::promise<void>> opt_promise = std::nullopt) {
    {
      auto lock = std::lock_guard(this->m_worker_mutex);
      this->m_events.emplace(publisher_name, ev, std::move(opt_promise));
    }
    m_work_available.notify_one();
  }

  /**
   * @brief Start the background worker thread if not already running.
   *
   * Blocks until the worker thread signals that it has started.
   */
  void start() {
    if (m_worker_thread.joinable()) return;
    auto started_promise = std::promise<void>{};
    m_started = started_promise.get_future();

    m_worker_thread = std::jthread([this, sp = std::move(started_promise)](std::stop_token st) mutable {
      startup();
      {
        auto start_lock = std::lock_guard(this->m_worker_mutex);
        sp.set_value();
      }
      while (!st.stop_requested() || !this->m_events.empty()) {
        auto lock = std::unique_lock(this->m_worker_mutex);
        m_work_available.wait(lock, [this, &st] { return !this->m_events.empty() || st.stop_requested(); });
        if (this->m_events.empty()) continue;

        auto next = std::move(this->m_events.front());
        this->m_events.pop();
        lock.unlock();

        auto& [publisher_name, ev, opt_promise] = next;

        process_event(publisher_name, ev);
        if (opt_promise) { opt_promise->set_value(); }
      }
      shutdown();
    });

    m_started.wait();
  }

  /**
   * @brief Request worker shutdown and join the thread.
   */
  void stop() {
    if (!m_worker_thread.joinable()) return;
    m_worker_thread.request_stop();
    m_work_available.notify_all();
    m_worker_thread.join();
  }

  /**
   * @brief Destructor requests stop and joins the worker if running.
   */
  virtual ~SubscriberAsyncBase() { stop(); }

  /**
   * @brief Whether the worker thread is currently running and not stopping.
   * @return `true` if joinable and stop not requested; otherwise `false`.
   */
  [[nodiscard]] bool running() const {
    return m_worker_thread.joinable() && !m_worker_thread.get_stop_token().stop_requested();
  }

protected:
  /**
   * @brief Dispatch a single event to its registered handler on the worker thread.
   *
   * @param publisher_name Source publisher’s name.
   * @param ev             The event to handle.
   *
   * Logs a warning if no handler is registered for the event’s tag.
   */
  virtual void process_event(const std::string& publisher_name, const EventBase<EventTypes...>& ev) {
    auto handler_copy = this->try_get_handler(ev.tag());
    if (!handler_copy) {
      std::cerr << std::format("No handler for event '{}' on subscriber '{}'", ev.tag(), this->m_name) << '\n';
      return;
    }

    using This = SubscriberAsyncBase<Event<EventTypes...>>;

    std::visit(
        [this, &publisher_name, &handler_copy]<typename ConcreteEvent>(const ConcreteEvent& real_ev) {
          using EvT = std::decay_t<ConcreteEvent>;
          auto& fn = std::get<std::function<void(This*, const std::string&, const EvT&)>>(handler_copy.value());
          fn(this, publisher_name, real_ev);
        },
        ev.event_data());
  }

  /**
   * @brief Hook invoked on worker thread after start but before processing the first event.
   */
  virtual void startup() {}

  /**
   * @brief Hook invoked on worker thread just before exit.
   */
  virtual void shutdown() {}

  std::condition_variable m_work_available;
  std::jthread m_worker_thread;
  std::future<void> m_started;
};

/**
 * @brief Convenience helper to create a shared synchronous subscriber.
 *
 * @tparam Event Event container type (e.g., `EventBase<...>`).
 * @param name   Subscriber name.
 * @return `std::shared_ptr<SubscriberSyncBase<Event>>`
 */
template <typename Event>
static std::shared_ptr<SubscriberSyncBase<Event>> MakeSharedSyncSubscriber(const std::string& name) {
  return std::make_shared<SubscriberSyncBase<Event>>(name);
}

/**
 * @brief Convenience helper to create a synchronous subscriber by value.
 *
 * @tparam Event Event container type (e.g., `EventBase<...>`).
 * @param name   Subscriber name.
 * @return `SubscriberSyncBase<Event>` by value.
 */
template <typename Event>
static SubscriberSyncBase<Event> MakeSyncSubscriber(const std::string& name) {
  return SubscriberSyncBase<Event>(name);
}

/**
 * @brief Convenience helper to create a shared asynchronous subscriber.
 *
 * @tparam Event  Event container type (e.g., `EventBase<...>`).
 * @param name    Subscriber name.
 * @param launch  Whether to start immediately (default: @ref LaunchType::now).
 * @return `std::shared_ptr<SubscriberAsyncBase<Event>>`
 */
template <typename Event>
static std::shared_ptr<SubscriberAsyncBase<Event>> MakeSharedAsyncSubscriber(const std::string& name,
                                                                             LaunchType launch = LaunchType::now) {
  return std::make_shared<SubscriberAsyncBase<Event>>(name, launch);
}

/**
 * @brief Convenience helper to create an asynchronous subscriber by value.
 *
 * @tparam Event  Event container type (e.g., `EventBase<...>`).
 * @param name    Subscriber name.
 * @param launch  Whether to start immediately (default: @ref LaunchType::now).
 * @return `SubscriberAsyncBase<Event>` by value.
 */
template <typename Event>
static SubscriberAsyncBase<Event> MakeAsyncSubscriber(const std::string& name, LaunchType launch = LaunchType::now) {
  return SubscriberAsyncBase<Event>(name, launch);
}
}  // namespace observe

#endif  // MGUID65_OBSERVE_SUBSCRIBER_HPP