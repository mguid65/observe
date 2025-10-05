/**
 * @author Matthew Guidry (mguid65)
 * @date 2025-10-04
 */

#ifndef MGUID65_OBSERVE_HPP
#define MGUID65_OBSERVE_HPP

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <format>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <ranges>
#include <shared_mutex>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "observe/common.hpp"
#include "observe/dispatcher.hpp"
#include "observe/event_base.hpp"
#include "observe/publisher.hpp"
#include "observe/subscriber.hpp"

namespace observe {

/**
 * @brief Connect a publisher and subscriber via a dispatcher for a specific event tag.
 *
 * This registers:
 *  - the publisher with the dispatcher for @p event_tag, and
 *  - the subscriber with the dispatcher on `(publisher.name(), event_tag)`,
 *    associating the provided @p handler.
 *
 * @tparam Publisher   Publisher type; must provide `name()` and `register_publisher_event`.
 * @tparam Subscriber  Subscriber type; must provide `register_subscriber_event`.
 * @tparam Dispatcher  Dispatcher type; accepts both registrations above.
 * @tparam EventTag    Tag type convertible to `std::string` (e.g., `std::string`, `std::string_view`).
 * @tparam Handler     A callable or handler variant accepted by the subscriber.
 *
 * @param pub       Publisher instance.
 * @param sub       Subscriber instance.
 * @param disp      Dispatcher instance.
 * @param event_tag Event tag to connect on.
 * @param handler   Handler to invoke on the subscriber when events with @p event_tag arrive.
 *
 * @par Example
 * @code
 * auto handler = observe::SubscriberSyncBase<MyEvents>::HandlerType{
 *   std::function<void(MySub*, const std::string&, const MyConcreteEvent&)>(
 *     [](MySub* self, const std::string& pub, const MyConcreteEvent& ev){ ... })
 * };
 * observe::Connect(pub, sub, disp, "my_event", handler);
 * @endcode
 */
template <typename Publisher, typename Subscriber, typename Dispatcher, typename EventTag, typename Handler>
void Connect(Publisher& pub, Subscriber& sub, Dispatcher& disp, const EventTag& event_tag, const Handler& handler) {
  pub.register_publisher_event(disp, event_tag);
  sub.register_subscriber_event(disp, pub.name(), event_tag, handler);
}

/**
 * @brief Connect a publisher and subscriber using a typed event tag (`Event::tag()`).
 *
 * This overload is convenient when using `EventTag<"...">`-style types or other
 * event types that expose a static `tag()` method returning a string.
 *
 * Registers the publisher for `Event::tag()` and the subscriber for the
 * `(publisher.name(), Event::tag())` route with the given @p handler.
 *
 * @tparam Event      Event type providing `static std::string tag()`.
 * @tparam Publisher  Publisher type; must provide `name()` and `register_publisher_event`.
 * @tparam Subscriber Subscriber type; must provide `register_subscriber_event`.
 * @tparam Dispatcher Dispatcher type used for the registration.
 * @tparam Handler    A callable or handler variant accepted by the subscriber.
 *
 * @param pub     Publisher instance.
 * @param sub     Subscriber instance.
 * @param disp    Dispatcher instance.
 * @param handler Handler to invoke when `Event::tag()` events are received.
 *
 * @par Example
 * @code
 * struct MyEvent : observe::EventTag<"my_event"> {};
 * observe::Connect<MyEvent>(pub, sub, disp, handler);
 * @endcode
 */
template <typename Event, typename Publisher, typename Subscriber, typename Dispatcher, typename Handler>
void Connect(Publisher& pub, Subscriber& sub, Dispatcher& disp, const Handler& handler) {
  pub.register_publisher_event(disp, Event::tag());
  sub.register_subscriber_event(disp, pub.name(), Event::tag(), handler);
}

}  // namespace observe

#endif  // MGUID65_OBSERVE_HPP