/**
 * @author Matthew Guidry (mguid65)
 * @date 2025-10-04
 */

#ifndef MGUID65_OBSERVE_PUBLISHER_HPP
#define MGUID65_OBSERVE_PUBLISHER_HPP

#include <format>
#include <future>
#include <iostream>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <vector>

#include "observe/common.hpp"
#include "observe/event_base.hpp"

namespace observe {

/**
 * @brief Publishes events of type `Event<EventTypes...>` to one or more dispatchers.
 *
 * This class manages registrations with one or more @ref Dispatcher instances
 * and provides methods to publish events either in a fire-and-forget manner
 * or in a blocking way that waits for subscribers to finish.
 *
 * @tparam Event       A class template taking `EventTypes...` (e.g., @ref EventBase).
 * @tparam EventTypes  The concrete event types that form the event set.
 *
 * @note Thread-safety: The publisher maintains an internal list of dispatchers
 *       protected by a shared mutex. Registering (mutation) acquires a unique
 *       lock; publishing acquires a shared lock.
 */
template <template <typename...> typename Event, typename... EventTypes>
class Publisher<Event<EventTypes...>> {
  using EventType = Event<EventTypes...>;
  using DispatcherType = Dispatcher<EventType>;

public:
  /**
   * @brief Construct a publisher with a human-readable name.
   * @param name Publisher identifier used for routing and diagnostics.
   */
  explicit Publisher(std::string name) : m_name{std::move(name)} {}

  /**
   * @brief Register this publisher and its event tags with a dispatcher.
   *
   * Registers the publisher with @p disp and forwards event tag(s) used to
   * route events. Multiple dispatchers may be registered over the lifetime of
   * the publisher.
   *
   * @tparam EventTags  Arbitrary tag types accepted by the dispatcher.
   * @param disp        Dispatcher to (find or) attach to.
   * @param event_tags  One or more event tags to register under this publisher.
   */
  template <typename... EventTags>
  void register_publisher_event(DispatcherType& disp, EventTags&&... event_tags) {
    auto lock = std::unique_lock(m_mutex);
    find_or_emplace(disp).register_publisher(this, event_tags...);
  }

  /**
   * @brief Publish an event to all registered dispatchers (non-blocking).
   *
   * If no dispatchers are registered, a warning is printed to `std::cerr`
   * and the call returns.
   *
   * @param ev The event to publish.
   */
  void publish(const EventBase<EventTypes...>& ev) {
    auto lock = std::shared_lock(m_mutex);
    if (m_dispatchers.empty()) {
      std::cerr << std::format("Event published with no registered dispatcher") << '\n';
      return;
    }

    for (auto& disp : m_dispatchers) { disp.get().publish(m_name, ev); }
  }

  /**
   * @brief Publish an event and block until all relevant subscribers complete.
   *
   * Publishes the event to each registered dispatcher that has at least one
   * subscriber for `(publisher=name(), event=ev.tag())`. For each such dispatcher,
   * waits for all subscriber futures to resolve before returning.
   *
   * If no dispatchers are registered, a warning is printed to `std::cerr`
   * and the call returns immediately.
   *
   * @param ev The event to publish.
   *
   * @note This method assumes the dispatcher’s `publish` overload can take a
   *       `std::promise<std::vector<std::future<void>>>` to signal subscriber
   *       notification completion.
   */
  void publish_blocking(const EventBase<EventTypes...>& ev) {
    auto lock = std::shared_lock(m_mutex);
    if (m_dispatchers.empty()) {
      std::cerr << "Event published with no registered dispatcher\n";
      return;
    }
    for (auto& disp : m_dispatchers) {
      if (disp->has_subscriber(m_name, ev.tag())) {
        auto subs_notified_promise = std::promise<std::vector<std::future<void>>>{};
        auto subs_notified_result = subs_notified_promise.get_future();
        disp->publish(m_name, ev, std::move(subs_notified_promise));
        for (auto& f : subs_notified_result.get()) f.get();
      }
    }
  }

  /**
   * @brief Returns the publisher’s name (as used for routing).
   * @return Const reference to the name string.
   */
  [[nodiscard]] const std::string& name() const { return m_name; }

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

  std::shared_mutex m_mutex;
  std::string m_name;
  std::vector<std::reference_wrapper<DispatcherType>> m_dispatchers{};
};

/**
 * @brief Convenience helper to create a shared @ref Publisher.
 *
 * @tparam Event The event container type (e.g., `EventBase<...>`).
 * @param name   Publisher name.
 * @return `std::shared_ptr<Publisher<Event>>`
 */
template <typename Event>
static std::shared_ptr<Publisher<Event>> MakeSharedPublisher(const std::string& name) {
  return std::make_shared<Publisher<Event>>(name);
}

/**
 * @brief Convenience helper to create a value @ref Publisher.
 *
 * @tparam Event The event container type (e.g., `EventBase<...>`).
 * @param name   Publisher name.
 * @return `Publisher<Event>` by value.
 */
template <typename Event>
static Publisher<Event> MakePublisher(const std::string& name) {
  return Publisher<Event>(name);
}

}  // namespace observe

#endif  // MGUID65_OBSERVE_PUBLISHER_HPP