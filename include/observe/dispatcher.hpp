/**
 * @author Matthew Guidry (mguid65)
 * @date 2025-10-04
 */

#ifndef MGUID65_OBSERVE_DISPATCHER_HPP
#define MGUID65_OBSERVE_DISPATCHER_HPP

#include <future>
#include <mutex>
#include <optional>
#include <queue>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include "observe/common.hpp"
#include "observe/event_base.hpp"
#include "observe/publisher.hpp"
#include "observe/subscriber.hpp"

namespace observe {

/**
 * @brief Routes events between publishers and subscribers.
 *
 * Maintains:
 *  - a registry of valid `(publisher,eventTag)` routes,
 *  - subscriber lists (sync and async) for each route,
 *  - a queue of published events to process on a worker thread.
 *
 * @tparam Event       A class template taking `EventTypes...` (e.g., @ref EventBase).
 * @tparam EventTypes  The concrete event alternatives.
 */
template <template <typename...> typename Event, typename... EventTypes>
class Dispatcher<Event<EventTypes...>> {
public:
  Dispatcher() = delete;
  Dispatcher(const Dispatcher&) = delete;
  Dispatcher(Dispatcher&&) = delete;
  Dispatcher& operator=(const Dispatcher&) = delete;
  Dispatcher& operator=(Dispatcher&&) = delete;

  /**
   * @brief Construct a dispatcher.
   *
   * @param name   Human-readable name.
   * @param launch Start the worker thread immediately (@ref LaunchType::now) or later via @ref start().
   */
  explicit Dispatcher(std::string name, LaunchType launch = LaunchType::now) : m_name(std::move(name)) {
    if (launch == LaunchType::now) start();
  }

  /**
   * @brief Register a publisher and the event tags it may emit.
   *
   * This defines valid routes the dispatcher will accept from @p pub.
   * Publishing an unregistered `(publisher,event)` is rejected with a warning.
   *
   * @tparam TEventTags  Types convertible to `std::string` (e.g., `std::string`, `std::string_view`).
   * @param pub          Publisher instance.
   * @param event_tags   One or more event tags emitted by the publisher.
   */
  template <typename... TEventTags>
  void register_publisher(Publisher<Event<EventTypes...>>* pub, TEventTags&&... event_tags) {
    auto lock = std::scoped_lock(m_worker_mutex);
    (m_registered_pub_events.insert(RouteKey{pub->name(), std::string(event_tags)}), ...);
  }

  /**
   * @brief Register an asynchronous subscriber for (publisher,eventTag).
   *
   * @tparam TEventTags Types convertible to `std::string`.
   * @param sub             Subscriber to notify asynchronously.
   * @param publisher_name  Name of the publisher.
   * @param event_tags      One or more event tags to subscribe to.
   */
  template <typename... TEventTags>
  void register_subscriber(SubscriberAsyncBase<Event<EventTypes...>>* sub, const std::string& publisher_name,
                           TEventTags&&... event_tags) {
    auto lock = std::scoped_lock(m_worker_mutex);
    (m_async_subscribers[RouteKey{publisher_name, std::string(event_tags)}].push_back(sub), ...);
  }

  /**
   * @brief Register a synchronous subscriber for (publisher,eventTag).
   *
   * Synchronous subscribers are enqueued and can be processed on the caller's
   * thread (see @ref SubscriberSyncBase::process_events). For blocking
   * publications, the dispatcher will invoke `process_events()` before returning.
   *
   * @tparam TEventTags Types convertible to `std::string`.
   * @param sub             Subscriber to notify synchronously.
   * @param publisher_name  Name of the publisher.
   * @param event_tags      One or more event tags to subscribe to.
   */
  template <typename... TEventTags>
  void register_subscriber(SubscriberSyncBase<Event<EventTypes...>>* sub, const std::string& publisher_name,
                           TEventTags&&... event_tags) {
    auto lock = std::scoped_lock(m_worker_mutex);
    (m_sync_subscribers[RouteKey{publisher_name, std::string(event_tags)}].push_back(sub), ...);
  }

  /**
   * @brief Publish an event into the dispatcher’s queue.
   *
   * Non-blocking by default. If @p opt_promise is supplied, the call becomes
   * *blocking*: the dispatcher will collect one `std::future<void>` for each
   * subscriber notification and set the provided promise once all are complete.
   *
   * If the `(publisher_name, ev.tag())` route is not registered, the event is
   * rejected and a warning is printed.
   *
   * @param publisher_name Name of the source publisher.
   * @param ev             The event to publish.
   * @param opt_promise    Optional promise that will receive a vector of
   *                       subscriber completion futures (one per notified sub).
   */
  void publish(const std::string& publisher_name, const EventBase<EventTypes...>& ev,
               std::optional<std::promise<std::vector<std::future<void>>>> opt_promise = std::nullopt) {
    const auto key = RouteKey{publisher_name, ev.tag()};
    {
      auto lock = std::unique_lock(m_worker_mutex);
      if (!m_registered_pub_events.contains(key)) {
        std::cerr << std::format("No registered (publisher='{}', event='{}') route", publisher_name, ev.tag()) << '\n';
        return;
      }
      const auto was_empty = m_events.empty();
      m_events.emplace(publisher_name, ev, std::move(opt_promise));
      if (was_empty) m_work_available.notify_one();
    }
  }

  /**
   * @brief Start the background worker thread if not already running.
   *
   * Blocks until the worker thread signals startup completion.
   */
  void start() {
    if (m_worker_thread.joinable()) return;
    auto started_promise = std::promise<void>{};
    m_started = started_promise.get_future();

    m_worker_thread = std::jthread([this, sp = std::move(started_promise)](std::stop_token st) mutable {
      {
        auto start_lock = std::lock_guard(m_worker_mutex);
        sp.set_value();
      }
      while (!st.stop_requested() || !m_events.empty()) {
        auto lock = std::unique_lock(m_worker_mutex);
        m_work_available.wait(lock, [this, &st] { return !m_events.empty() || st.stop_requested(); });
        if (m_events.empty()) continue;

        auto next_event_info = std::move(m_events.front());
        m_events.pop();
        lock.unlock();

        auto& [publisher_name, event, opt_promise] = next_event_info;

        const auto blocking = opt_promise.has_value();
        auto sub_finished_results = std::vector<std::future<void>>{};

        auto route_once_async = [&](const RouteKey& key) {
          struct Item {
            SubscriberAsyncBase<Event<EventTypes...>>* subscriber;
            std::optional<std::promise<void>> done_promise;
          };
          auto to_call = std::vector<Item>{};

          {
            auto inner_lock = std::scoped_lock(m_worker_mutex);
            if (auto it = m_async_subscribers.find(key); it != m_async_subscribers.end()) {
              to_call.reserve(it->second.size());
              for (auto* sub : it->second) {
                if (blocking) {
                  auto done_promise = std::promise<void>{};
                  sub_finished_results.push_back(done_promise.get_future());
                  to_call.push_back({sub, std::move(done_promise)});
                } else {
                  to_call.push_back({sub, std::nullopt});
                }
              }
            }
          }

          for (auto& item : to_call) {
            if (item.done_promise)
              item.subscriber->accept(publisher_name, event, std::move(*item.done_promise));
            else
              item.subscriber->accept(publisher_name, event, std::nullopt);
          }
        };

        auto route_once_sync = [&](const RouteKey& key) {
          auto to_process = std::vector<SubscriberSyncBase<Event<EventTypes...>>*>{};

          {
            auto inner_lock = std::scoped_lock(m_worker_mutex);
            if (auto it = m_sync_subscribers.find(key); it != m_sync_subscribers.end()) {
              for (auto* sub : it->second) {
                auto done_promise = std::promise<void>{};
                auto done_future = done_promise.get_future();
                sub_finished_results.push_back(std::move(done_future));
                sub->accept(publisher_name, event, std::move(done_promise));
                if (blocking) to_process.push_back(sub);
              }
            }
          }

          if (blocking) {
            for (auto* sub : to_process) { sub->process_events(); }
          }
        };

        auto key = RouteKey{publisher_name, event.tag()};
        route_once_async(key);
        route_once_sync(key);

        if (blocking) { opt_promise->set_value(std::move(sub_finished_results)); }
      }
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
   * @brief Two dispatchers are equal if their names match.
   *
   * @note This is pretty weak equality considering that we cannot constrain the uniqueness of the name on the dispatcher
   */
  friend bool operator==(const Dispatcher& lhs, const Dispatcher& rhs) { return lhs.name() == rhs.name(); }

  /**
   * @brief Dispatcher name.
   * @return Const reference to the name string.
   */
  [[nodiscard]] const std::string& name() const { return m_name; }

  /**
   * @brief Whether any subscriber exists for a (publisher,eventTag) route.
   *
   * @param pub_name  Publisher name.
   * @param event_tag Event tag.
   * @return `true` if there is at least one sync or async subscriber; otherwise `false`.
   */
  bool has_subscriber(const std::string& pub_name, const std::string& event_tag) const {
    auto lock = std::scoped_lock(m_worker_mutex);
    auto key = RouteKey{pub_name, event_tag};
    return (m_async_subscribers.contains(key)) || (m_sync_subscribers.contains(key));
  }

  /**
   * @brief Whether the worker thread is running and hasn't been stop requested.
   */
  bool running() const { return m_worker_thread.joinable() && !m_worker_thread.get_stop_token().stop_requested(); }

  /**
   * @brief Destructor stops the worker and requests async subscribers to stop.
   */
  ~Dispatcher() {
    stop();

    auto lock = std::scoped_lock(m_worker_mutex);
    for (auto& [_, subs] : m_async_subscribers) {
      for (auto* s : subs) s->stop();
    }
  }

private:
  std::string m_name;

  std::condition_variable m_work_available;
  std::jthread m_worker_thread;
  std::future<void> m_started;

  mutable std::mutex m_worker_mutex;

  std::unordered_set<RouteKey, RouteKeyHash> m_registered_pub_events;
  std::unordered_map<RouteKey, std::vector<Publisher<Event<EventTypes...>>*>, RouteKeyHash> m_publishers_dummy_;

  std::unordered_map<RouteKey, std::vector<SubscriberSyncBase<Event<EventTypes...>>*>, RouteKeyHash> m_sync_subscribers;
  std::unordered_map<RouteKey, std::vector<SubscriberAsyncBase<Event<EventTypes...>>*>, RouteKeyHash> m_async_subscribers;

  std::queue<std::tuple<std::string, EventBase<EventTypes...>, std::optional<std::promise<std::vector<std::future<void>>>>>>
      m_events{};
};

/**
 * @brief Convenience helper to create a shared @ref Dispatcher.
 *
 * @tparam Event Event container type (e.g., `EventBase<...>`).
 * @param name   Dispatcher name.
 * @param launch Whether to start immediately (default: @ref LaunchType::now).
 * @return `std::shared_ptr<Dispatcher<Event>>`
 */
template <typename Event>
static std::shared_ptr<Dispatcher<Event>> MakeSharedDispatcher(const std::string& name, LaunchType launch = LaunchType::now) {
  return std::make_shared<Dispatcher<Event>>(name, launch);
}

/**
 * @brief Convenience helper to create a @ref Dispatcher by value.
 *
 * @tparam Event Event container type (e.g., `EventBase<...>`).
 * @param name   Dispatcher name.
 * @param launch Whether to start immediately (default: @ref LaunchType::now).
 * @return `Dispatcher<Event>` by value.
 */
template <typename Event>
static Dispatcher<Event> MakeDispatcher(const std::string& name, LaunchType launch = LaunchType::now) {
  return Dispatcher<Event>(name, launch);
}

}  // namespace observe

#endif  // MGUID65_OBSERVE_DISPATCHER_HPP
