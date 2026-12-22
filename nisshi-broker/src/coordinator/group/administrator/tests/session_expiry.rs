// Copyright (c) Solace Corporation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Tests of how `Controller` expires the members whose sessions have lapsed, by their stored last
//! contact. Each group is built from the document that storage holds, as `Controller` builds it.
//! Each test reads the group into [`Contacts`] at `START`, so that the instants it passes on the
//! monotonic clock run in step with the wall-clock times it passes.

use bytes::Bytes;
use nisshi_sans_io::join_group_response::JoinGroupResponseMember;
use nisshi_storage::{GroupMember, GroupRebalance, GroupState, JoinPhase, PendingSync};
use pretty_assertions::assert_eq;

use super::super::*;

pub(super) const GROUP: &str = "group";
pub(super) const SESSION_TIMEOUT_MS: i32 = 10_000;
pub(super) const SESSION_TIMEOUT: Duration = Duration::from_millis(10_000);
const REBALANCE_TIMEOUT_MS: i32 = 60_000;

/// Returns the time `millis` after the start of a test.
pub(super) fn at(millis: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000) + Duration::from_millis(millis)
}

/// Returns the instant `millis` after the start of a test, on the monotonic clock.
pub(super) fn monotonic_at(start: tokio::time::Instant, millis: u64) -> tokio::time::Instant {
    start + Duration::from_millis(millis)
}

/// Returns the contacts of `group` as read at `start`.
pub(super) fn read_at(group: &Wrapper, start: tokio::time::Instant) -> Contacts {
    let mut contacts = Contacts::default();
    contacts.observe(GROUP, group, start);
    contacts
}

/// Settles `group` at `millis` after the start of a test, on both clocks.
pub(super) fn settle_at(
    group: Wrapper,
    contacts: &Contacts,
    start: tokio::time::Instant,
    millis: u64,
) -> Wrapper {
    settle_with_sessions(
        group,
        GROUP,
        at(millis),
        contacts,
        monotonic_at(start, millis),
    )
}

/// Returns members with the given ids, each last in contact at the given time.
fn members(last_contacts: &[(&str, u64)]) -> BTreeMap<String, GroupMember> {
    last_contacts
        .iter()
        .map(|(member_id, millis)| {
            (
                (*member_id).to_owned(),
                GroupMember {
                    join_response: JoinGroupResponseMember::default()
                        .member_id((*member_id).to_owned())
                        .metadata(Bytes::from_static(b"m")),
                    last_contact: Some(at(*millis)),
                    ..GroupMember::default()
                },
            )
        })
        .collect()
}

/// Returns a group at generation 1, led by `leader`, with the session timeout below the
/// rebalance timeout, as with clients' defaults.
fn group(state: GroupState, last_contacts: &[(&str, u64)], rebalance: GroupRebalance) -> Wrapper {
    Wrapper::from_group_detail(GroupDetail {
        session_timeout_ms: SESSION_TIMEOUT_MS,
        rebalance_timeout_ms: Some(REBALANCE_TIMEOUT_MS),
        members: members(last_contacts),
        generation_id: 1,
        skip_assignment: Some(false),
        inception: at(0),
        state,
        rebalance: Box::new(rebalance),
    })
}

/// Returns a forming group at generation 1, led by `leader`.
fn forming(
    leader: &str,
    last_contacts: &[(&str, u64)],
    join_phase: Option<JoinPhase>,
    pending_sync: Option<PendingSync>,
) -> Wrapper {
    group(
        GroupState::Forming {
            protocol_type: Some("consumer".to_owned()),
            protocol_name: Some("range".to_owned()),
            leader: Some(leader.to_owned()),
        },
        last_contacts,
        GroupRebalance {
            join_phase,
            pending_sync,
            pending_members: BTreeMap::new(),
        },
    )
}

/// Returns a stable group at generation 1, led by `leader`.
pub(super) fn formed(leader: &str, last_contacts: &[(&str, u64)]) -> Wrapper {
    group(
        GroupState::Formed {
            protocol_type: "consumer".to_owned(),
            protocol_name: "range".to_owned(),
            leader: leader.to_owned(),
            assignments: BTreeMap::new(),
        },
        last_contacts,
        GroupRebalance::default(),
    )
}

fn join_phase(deadline: SystemTime, joined: &[&str]) -> Option<JoinPhase> {
    Some(JoinPhase {
        deadline,
        joined: joined
            .iter()
            .map(|member_id| (*member_id).to_owned())
            .collect(),
        initial_delay: None,
    })
}

fn pending_sync(deadline: SystemTime, members: &[&str]) -> Option<PendingSync> {
    Some(PendingSync {
        deadline,
        members: members
            .iter()
            .map(|member_id| (*member_id).to_owned())
            .collect(),
    })
}

#[test]
fn settle_leaves_sessions_to_the_expire_member_step() {
    let start = tokio::time::Instant::now();
    let group = formed("leader", &[("leader", 0), ("follower", 0)]);
    let contacts = read_at(&group, start);

    let settled = group.clone().settle(GROUP, at(20_000));
    assert_eq!(group, settled);

    let settled = settle_at(group, &contacts, start, 20_000);
    assert!(settled.member_ids().is_empty());
}

#[test]
fn session_lapses_when_the_whole_timeout_has_passed() {
    let start = tokio::time::Instant::now();
    let mut contacts = read_at(&formed("leader", &[("leader", 0), ("follower", 0)]), start);

    // The leader's contact at 9 s is read at 9 s on the monotonic clock. The follower's contact
    // at 0 is read at the start, and the session timeout is 10 s. 1 ms before 10 s the follower
    // is still in time, and at 10 s its session has lapsed, as Kafka's timer fires at the
    // deadline.
    let group = formed("leader", &[("leader", 9_000), ("follower", 0)]);
    contacts.observe(GROUP, &group, monotonic_at(start, 9_000));

    let settled = settle_at(group.clone(), &contacts, start, 9_999);
    assert_eq!(group, settled);

    let settled = settle_at(group, &contacts, start, 10_000);
    assert_eq!(vec!["leader".to_owned()], settled.member_ids());
}

#[test]
fn expiry_that_ends_the_join_phase_keeps_the_members_that_joined() {
    // Both sessions have lapsed. "joined" is parked until "absent" goes, and the join phase that
    // then ends restarts its session.
    let group = forming(
        "joined",
        &[("absent", 0), ("joined", 0)],
        join_phase(at(60_000), &["joined"]),
        None,
    );
    let start = tokio::time::Instant::now();
    let contacts = read_at(&group, start);

    let settled = settle_at(group, &contacts, start, 20_000);

    assert_eq!(vec!["joined".to_owned()], settled.member_ids());
    assert_eq!(2, settled.generation_id());
    assert_eq!(None, settled.join_phase());
}

#[test]
fn expiry_that_starts_a_rebalance_keeps_the_members_that_synced() {
    // Both sessions have lapsed. "synced" is parked until "late" goes, and the rebalance that then
    // starts restarts its session.
    let group = forming(
        "late",
        &[("late", 0), ("synced", 0)],
        None,
        pending_sync(at(60_000), &["late"]),
    );
    let start = tokio::time::Instant::now();
    let contacts = read_at(&group, start);

    let settled = settle_at(group, &contacts, start, 20_000);

    assert_eq!(vec!["synced".to_owned()], settled.member_ids());
    assert_eq!(
        Some(at(20_000) + Duration::from_millis(60_000)),
        settled.join_phase().map(|join_phase| join_phase.deadline)
    );
}

/// The coordinator gives the lapsed member a whole session from its first read of the group,
/// because it can't know how long the member was silent before. Once the session has passed on
/// the monotonic clock, a join removes the member, and keeps the leader, which sent a heartbeat.
#[tokio::test(start_paused = true)]
async fn join_through_the_controller_removes_a_member_whose_session_has_lapsed() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    let controller = Controller::with_storage(storage.clone())?;

    let now = SystemTime::now();
    let mut group = GroupDetail::from(&formed("leader", &[("leader", 0), ("lapsed", 0)]));
    for (member_id, last_contact) in [("leader", now), ("lapsed", now - Duration::from_secs(60))] {
        if let Some(member) = group.members.get_mut(member_id) {
            member.last_contact = Some(last_contact);
        }
    }

    _ = storage
        .update_group(GROUP, group, None)
        .await
        .map_err(|error| Error::Message(format!("store the group: {error:?}")))?;

    let described = describe(&controller).await?;
    assert_eq!(vec!["lapsed".to_owned(), "leader".to_owned()], described);

    tokio::time::advance(SESSION_TIMEOUT - Duration::from_millis(1)).await;

    let Body::HeartbeatResponse(heartbeat) = controller.heartbeat(GROUP, 1, "leader", None).await?
    else {
        return Err(Error::Message(String::from("not a Heartbeat response")));
    };
    assert_eq!(i16::from(ErrorCode::None), heartbeat.error_code);

    tokio::time::advance(Duration::from_millis(2)).await;

    // A new member gets MEMBER_ID_REQUIRED at once, after the coordinator has settled the group.
    let protocols = [JoinGroupRequestProtocol::default()
        .name("range".into())
        .metadata(Bytes::from_static(b"m"))];

    _ = controller
        .join(
            9,
            Some("client"),
            None,
            GROUP,
            SESSION_TIMEOUT_MS,
            Some(REBALANCE_TIMEOUT_MS),
            "",
            None,
            "consumer",
            Some(&protocols),
            None,
        )
        .await?;

    let (stored, _) = storage
        .group_with_version(GROUP)
        .await?
        .ok_or_else(|| Error::Message(String::from("the group isn't stored")))?;

    assert_eq!(
        vec!["leader".to_owned()],
        Wrapper::from_group_detail(stored).member_ids()
    );
    Ok(())
}

/// Returns the ids of the members that `controller` describes in the group, in order.
pub(super) async fn describe<O>(controller: &Controller<O>) -> Result<Vec<String>>
where
    O: Storage + Clone,
{
    let Body::DescribeGroupsResponse(response) = controller
        .describe_groups(Some(&[GROUP.to_owned()]), false)
        .await?
    else {
        return Err(Error::Message(String::from(
            "not a DescribeGroups response",
        )));
    };

    let mut member_ids = response
        .groups
        .unwrap_or_default()
        .into_iter()
        .flat_map(|group| group.members.unwrap_or_default())
        .map(|member| member.member_id)
        .collect::<Vec<_>>();

    member_ids.sort();
    Ok(member_ids)
}
