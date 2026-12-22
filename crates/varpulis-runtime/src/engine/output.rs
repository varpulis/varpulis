//! What a stream gives the host: each event a `.to()` takes, as it is where
//! the `.to()` stands, and the stream's results (`docs/language/syntax.md`,
//! Output Routing).
//!
//! Each goes by a [`Route`]: a `.to()` of the stream, or none. The results go
//! out at the end of the pipeline, by the last `.to()` when nothing after it
//! changes them, by none otherwise. Any other `.to()` gives the events that
//! reach it as they pass.
//!
//! An output is given by the call that makes it, so a snapshot holds none.

use std::collections::HashMap;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use varpulis_core::ast::{ConfigValue, ConnectorParam};

use super::evaluator::{self, TopicPart};
use super::pipeline;
use super::types::{RuntimeOp, SinkBinding};
use crate::event::{Event, SharedEvent};

/// The parameter that names a topic.
const TOPIC: &str = "topic";

/// The topics connectors declare, by connector: that of a `.from()` or a
/// `.to()` that names none.
pub type DeclaredTopics<'p> = FxHashMap<&'p str, String>;

/// The topic `params` name for every event, a name being its own text, as a
/// `connector` or a `.from()` names one, and `declared` when they name none.
/// One that has no text (a duration, a list, a concatenation of anything but
/// strings) is none.
pub fn topic_of(params: &[ConnectorParam], declared: Option<&String>) -> Option<String> {
    let Some(topic) = params.iter().find(|param| param.name == TOPIC) else {
        return declared.cloned();
    };
    match &topic.value {
        ConfigValue::Concat(parts) if parts.iter().any(|part| part.as_string().is_none()) => None,
        topic => topic.to_value().key_text().map(|text| text.into_owned()),
    }
}

/// The other parameters of a `.from()` or a `.to()`, each as text.
pub fn other_params(params: &[ConnectorParam]) -> HashMap<String, String> {
    params
        .iter()
        .filter(|param| param.name != TOPIC)
        .map(|param| (param.name.clone(), param.value.to_text()))
        .collect()
}

/// The way an event a stream gives goes.
#[derive(Debug, Clone)]
pub struct Route {
    stream: Arc<str>,
    /// The `.to()`, or `None` for the results that go by none.
    sink: Option<SinkBinding>,
    /// The topic the `.to()` computes for each event, by parts; empty when
    /// it computes none.
    topic: Vec<TopicPart>,
    /// Whether the event takes the stream's name as it goes out. The events
    /// an `.emit()` or a `.process()` makes have their type, and a result has
    /// its own at the end of the pipeline.
    named: bool,
}

impl Route {
    /// The way of what `stream` gives by no `.to()`.
    pub fn without_to(stream: Arc<str>) -> Arc<Self> {
        Arc::new(Self {
            stream,
            sink: None,
            topic: Vec::new(),
            named: false,
        })
    }

    /// The stream whose events go this way.
    pub fn stream(&self) -> &str {
        &self.stream
    }

    /// The `.to()` as the program writes it.
    pub const fn sink(&self) -> Option<&SinkBinding> {
        self.sink.as_ref()
    }

    /// Give the host `events` this way. One whose topic has no value is not
    /// given, and counts in `values_left_out`; nor is one whose topic was
    /// cut, which counts in `calls_cut`.
    pub fn give(
        self: &Arc<Self>,
        events: &[SharedEvent],
        given: &mut OutgoingEvents,
        calls_cut: &mut u64,
        values_left_out: &mut u64,
    ) {
        let outgoing = |event: &SharedEvent, topic| Outgoing {
            event: Arc::clone(event),
            route: Arc::clone(self),
            topic,
        };
        if self.topic.is_empty() {
            given.extend(events.iter().map(|event| outgoing(event, None)));
            return;
        }
        let (cuts, left_out) = (evaluator::calls_cut(), evaluator::values_left_out());
        given.extend(events.iter().filter_map(|event| {
            let topic = evaluator::topic(&self.topic, event)?;
            Some(outgoing(event, Some(topic)))
        }));
        *calls_cut += evaluator::calls_cut() - cuts;
        *values_left_out += evaluator::values_left_out() - left_out;
    }
}

/// A `.to()` in a stream's pipeline.
#[derive(Debug)]
pub struct To {
    pub route: Arc<Route>,
    /// Whether nothing after it changes the stream's results: they go by it
    /// at the end of the pipeline.
    pub last: bool,
}

impl To {
    /// `.to(connector, params)` of `stream`, whose place [`place`] sets.
    pub fn new(
        stream: &str,
        connector: &str,
        params: &[ConnectorParam],
        declared: &DeclaredTopics<'_>,
    ) -> Self {
        let text = |text: &str| TopicPart::Text(text.into());
        let part = |part: &ConfigValue| match part {
            ConfigValue::Str(s) => text(s),
            ConfigValue::Ident(field) => TopicPart::Field(field.as_str().into()),
            _ => TopicPart::NoText,
        };
        let own = params.iter().find(|param| param.name == TOPIC);
        let mut parts = match own.map(|param| &param.value) {
            None => declared
                .get(connector)
                .map(|topic| text(topic))
                .into_iter()
                .collect(),
            Some(ConfigValue::Concat(parts)) => parts.iter().map(part).collect(),
            Some(name @ ConfigValue::Ident(_)) => vec![part(name)],
            Some(value) => {
                let topic = value.to_value();
                vec![topic
                    .key_text()
                    .map_or(TopicPart::NoText, |topic| text(&topic))]
            }
        };
        // The same for every event when it is made of strings alone.
        let texts: Option<String> = parts
            .iter()
            .map(|part| match part {
                TopicPart::Text(text) => Some(&**text),
                _ => None,
            })
            .collect();
        let topic = texts.filter(|_| !parts.is_empty());
        if topic.is_some() {
            parts.clear();
        }
        let sink = SinkBinding {
            stream: stream.to_string(),
            connector_name: connector.to_string(),
            topic,
            dynamic_topic: !parts.is_empty(),
            extra_params: other_params(params),
        };
        Self {
            route: Arc::new(Route {
                stream: Arc::from(stream),
                sink: Some(sink),
                topic: parts,
                named: false,
            }),
            last: false,
        }
    }
}

/// Set the place of each `.to()` of `stream` among its operators `ops`, and
/// give the way its results go: `None` when they do not go out, the stream
/// having no `.emit()`, no `.process()` and no `.to()`.
pub fn place(stream: &Arc<str>, ops: &mut [RuntimeOp]) -> Option<Arc<Route>> {
    let last = ops.iter().rposition(|op| {
        !matches!(
            op,
            RuntimeOp::Print(_) | RuntimeOp::Log(_) | RuntimeOp::Alert(_)
        )
    });
    let mut results = None;
    let mut named = true;
    for (i, op) in ops.iter_mut().enumerate() {
        match op {
            RuntimeOp::To(to) => {
                to.last = last == Some(i);
                Arc::make_mut(&mut to.route).named = named && !to.last;
                results = Some(if to.last {
                    Arc::clone(&to.route)
                } else {
                    Route::without_to(Arc::clone(stream))
                });
            }
            RuntimeOp::Emit(_) | RuntimeOp::EmitExpr(_) | RuntimeOp::Process(_) => {
                named = false;
                results = Some(Route::without_to(Arc::clone(stream)));
            }
            // They build events of their own.
            RuntimeOp::Aggregate(_)
            | RuntimeOp::PartitionedAggregate(_)
            | RuntimeOp::Sequence(_)
            | RuntimeOp::TrendAggregate(_)
            | RuntimeOp::Forecast(_) => named = true,
            // They pass on the events they take, whole or in part.
            RuntimeOp::WhereClosure(_)
            | RuntimeOp::WhereExpr(_)
            | RuntimeOp::Having(_)
            | RuntimeOp::Window(_)
            | RuntimeOp::PartitionedWindow(_)
            | RuntimeOp::PartitionedSlidingCountWindow(_)
            | RuntimeOp::Select(_)
            | RuntimeOp::Pattern(_)
            | RuntimeOp::Score(_)
            | RuntimeOp::Print(_)
            | RuntimeOp::Log(_)
            | RuntimeOp::Alert(_) => {}
        }
    }
    results
}

/// What one run of a pipeline gives the host: most of the time an event or
/// none, held without an allocation.
pub type OutgoingEvents = SmallVec<[Outgoing; 1]>;

/// An event on its way out of the engine.
#[derive(Debug)]
pub struct Outgoing {
    event: SharedEvent,
    route: Arc<Route>,
    /// The topic computed for this event, when its `.to()` computes one.
    topic: Option<Box<str>>,
}

impl Outgoing {
    /// The event a stream gives.
    pub fn event(&self) -> &Event {
        &self.event
    }

    /// The event in its output form, taken out of its `Arc` when the engine
    /// holds it alone, and a copy otherwise. The copy is held until the
    /// event's input event is done, and comes off its bytes (see
    /// `evaluator::hold_copy`): `None` past them, the copy not made.
    pub fn into_output(self) -> Option<Output> {
        let mut event = match Arc::try_unwrap(self.event) {
            Ok(event) => event,
            Err(shared) => pipeline::copied(&shared)?,
        };
        if self.route.named {
            event.event_type = Arc::clone(&self.route.stream);
        }
        varpulis_core::event_time::as_output(&mut event);
        Some(Output {
            event,
            route: self.route,
            topic: self.topic,
        })
    }
}

/// An event the engine gives its host, with the way it goes: what
/// `varpulis-engine` makes an `Emit` of.
#[doc(hidden)]
#[derive(Debug)]
pub struct Output {
    event: Event,
    route: Arc<Route>,
    topic: Option<Box<str>>,
}

impl Output {
    /// `event`, in its output form, that `stream` gives by no `.to()`.
    pub(super) fn without_to(stream: Arc<str>, mut event: Event) -> Self {
        varpulis_core::event_time::as_output(&mut event);
        Self {
            event,
            route: Route::without_to(stream),
            topic: None,
        }
    }

    /// The event alone.
    pub fn into_event(self) -> Event {
        self.event
    }

    /// The stream that gives it, the `.to()` it goes by with the topic of
    /// this event, and the event.
    pub fn into_parts(self) -> (Arc<str>, Option<SinkBinding>, Event) {
        let mut sink = self.route.sink.clone();
        if let (Some(sink), Some(topic)) = (&mut sink, self.topic) {
            sink.topic = Some(topic.into());
        }
        (Arc::clone(&self.route.stream), sink, self.event)
    }
}
