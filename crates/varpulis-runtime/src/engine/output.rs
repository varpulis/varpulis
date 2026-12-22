//! What a stream gives the host: each event a `.to()` takes, as it is where
//! the `.to()` stands, and the stream's results (`docs/language/syntax.md`,
//! Output Routing).
//!
//! Each goes by a [`Route`]: a `.to()` of the stream, or none. The results go
//! out at the end of the pipeline, by the last `.to()` when nothing after it
//! changes them, by none otherwise. Any other `.to()` gives the events that
//! reach it as they pass.
//!
//! An event goes out without the fields it holds for the engine alone
//! ([`Internals`]), whichever way it goes.
//!
//! An output is given by the call that makes it, so a snapshot holds none.

use std::collections::HashMap;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use varpulis_core::ast::ConnectorParam;
use varpulis_core::event::TYPE_KEY;
use varpulis_core::validate::args::{topic_parts, TopicPart, TOPIC};

use super::internals::Internals;
use super::types::{RuntimeOp, SinkBinding};
use super::{evaluator, pipeline};
use crate::event::{Event, SharedEvent};

/// The topics connectors declare, by connector: that of a `.from()` or a
/// `.to()` that names none.
pub type DeclaredTopics<'p> = FxHashMap<&'p str, String>;

/// The parts of the topic `params` name, when they name one. `Err`, with what
/// is wrong, for a value that is the topic of no event ([`topic_parts`]).
fn own_topic(params: &[ConnectorParam]) -> Result<Option<Vec<TopicPart>>, String> {
    let own = params.iter().find(|param| param.name == TOPIC);
    own.map(|param| topic_parts(&param.value)).transpose()
}

/// The topic the parameters of a `connector` or a `.from()` name, where a
/// name is its own text, and `declared` when they name none. `Err` as
/// [`own_topic`] gives it.
pub fn topic_of(
    params: &[ConnectorParam],
    declared: Option<&String>,
) -> Result<Option<String>, String> {
    let text = |part: &TopicPart| match part {
        TopicPart::Text(text) | TopicPart::Name(text) => text.clone(),
    };
    Ok(match own_topic(params)? {
        Some(parts) => Some(parts.iter().map(text).collect()),
        None => declared.cloned(),
    })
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
    /// The fields the event leaves out as it goes out: those it holds for the
    /// engine alone. Set once every stream is loaded
    /// (`Engine::find_internals`).
    pub internals: Option<Arc<Internals>>,
}

impl Route {
    /// The way of what `stream` gives by no `.to()`.
    pub fn without_to(stream: Arc<str>) -> Arc<Self> {
        Arc::new(Self {
            stream,
            sink: None,
            topic: Vec::new(),
            named: false,
            internals: None,
        })
    }

    /// Whether the topic it computes reads the type of the event.
    fn reads_the_type(&self) -> bool {
        let ty = TopicPart::Name(TYPE_KEY.into());
        self.topic.contains(&ty)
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
    /// given, and counts in `outputs_without_topic`; nor is one whose topic
    /// was cut, which counts in `calls_cut`.
    pub fn give(
        self: &Arc<Self>,
        events: &[SharedEvent],
        given: &mut OutgoingEvents,
        calls_cut: &mut u64,
        outputs_without_topic: &mut u64,
    ) {
        let outgoing = |event: &SharedEvent, topic| Outgoing {
            event: Arc::clone(event),
            route: Arc::clone(self),
            topic,
        };
        if self.topic.is_empty() {
            for event in events {
                given.push(outgoing(event, None));
            }
            return;
        }
        let cuts = evaluator::calls_cut();
        for event in events {
            let topic = evaluator::topic(&self.topic, event, outputs_without_topic);
            if topic.is_some() {
                given.push(outgoing(event, topic));
            }
        }
        *calls_cut += evaluator::calls_cut() - cuts;
    }
}

/// A `.to()` in a stream's pipeline.
#[derive(Debug)]
pub struct To {
    pub route: Arc<Route>,
    /// Whether the stream's results go by it at the end of the pipeline:
    /// nothing after it changes them, nor does the end what its topic reads.
    pub last: bool,
}

impl To {
    /// `.to(connector, params)` of `stream`, whose place [`place`] sets. `Err`
    /// as [`own_topic`] gives it.
    pub fn new(
        stream: &str,
        connector: &str,
        params: &[ConnectorParam],
        declared: &DeclaredTopics<'_>,
    ) -> Result<Self, String> {
        let own = own_topic(params)?;
        // The same for every event when it is made of texts alone.
        let text = |part: &TopicPart| match part {
            TopicPart::Text(text) => Some(text.clone()),
            TopicPart::Name(_) => None,
        };
        let (topic, computed) = match own {
            None => (declared.get(connector).cloned(), Vec::new()),
            Some(parts) => match parts.iter().map(text).collect::<Option<String>>() {
                Some(topic) => (Some(topic), Vec::new()),
                None => (None, parts),
            },
        };
        let sink = SinkBinding {
            stream: stream.to_string(),
            connector_name: connector.to_string(),
            topic,
            dynamic_topic: !computed.is_empty(),
            extra_params: Arc::new(other_params(params)),
        };
        Ok(Self {
            route: Arc::new(Route {
                stream: Arc::from(stream),
                sink: Some(sink),
                topic: computed,
                named: false,
                internals: None,
            }),
            last: false,
        })
    }
}

/// Set the place of each `.to()` of `stream` among its operators `ops`, and
/// give the way its results go: `None` when they do not go out, the stream
/// having no `.emit()`, no `.process()` and no `.to()`, or when they went by
/// the last `.to()` as they passed.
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
                let ends = last == Some(i);
                // The results take the stream's name at the end of the
                // pipeline: a topic that reads the type of the event is
                // computed before they do.
                to.last = ends && !(named && to.route.reads_the_type());
                Arc::make_mut(&mut to.route).named = named && !to.last;
                results = if to.last {
                    Some(Arc::clone(&to.route))
                } else {
                    (!ends).then(|| Route::without_to(Arc::clone(stream)))
                };
            }
            RuntimeOp::Emit(_) | RuntimeOp::EmitExpr(_) | RuntimeOp::Process(_) => {
                named = false;
                results = Some(Route::without_to(Arc::clone(stream)));
            }
            // They build events of their own.
            RuntimeOp::Sequence(_)
            | RuntimeOp::Aggregate(_)
            | RuntimeOp::PartitionedAggregate(_)
            | RuntimeOp::TrendAggregate(_) => named = true,
            // They pass on the events they take.
            RuntimeOp::Select(_)
            | RuntimeOp::WhereClosure(_)
            | RuntimeOp::WhereExpr(_)
            | RuntimeOp::Having(_)
            | RuntimeOp::Window(_)
            | RuntimeOp::PartitionedWindow(_)
            | RuntimeOp::PartitionedSlidingCountWindow(_)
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
        let internals = self.route.internals.as_deref();
        let mut event = match (Arc::try_unwrap(self.event), internals) {
            (Ok(event), None) => event,
            (Ok(mut event), Some(internals)) => {
                event.data.retain(|name, _| !internals.hold(name));
                event
            }
            (Err(shared), None) => pipeline::copied(&shared)?,
            (Err(shared), Some(internals)) => {
                pipeline::copied_fields(&shared, |name| !internals.hold(name))?
            }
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
