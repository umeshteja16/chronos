#![allow(unsafe_code)]

use std::{io, mem::MaybeUninit, net::UdpSocket, os::fd::AsRawFd, ptr};

use super::{MAX_BATCH_SIZE, ReceiveSlot};

pub(super) fn receive(socket: &UdpSocket, slots: &mut [ReceiveSlot]) -> io::Result<usize> {
    let mut vectors = [MaybeUninit::<libc::iovec>::uninit(); MAX_BATCH_SIZE];
    let mut messages = [MaybeUninit::<libc::mmsghdr>::uninit(); MAX_BATCH_SIZE];
    loop {
        // SAFETY: A zeroed msghdr has null pointers and zero scalar fields. We
        // supply one I/O vector per message and request neither address nor control data.
        let mut header: libc::msghdr = unsafe { std::mem::zeroed() };
        header.msg_iovlen = 1;
        for ((slot, vector), message) in slots.iter_mut().zip(&mut vectors).zip(&mut messages) {
            header.msg_iov = vector.write(libc::iovec {
                iov_base: slot.payload.as_mut_ptr().cast(),
                iov_len: slot.payload.len(),
            });
            message.write(libc::mmsghdr {
                msg_hdr: header,
                msg_len: 0,
            });
        }

        // SAFETY: The initialized message prefix has slots.len() entries. Each
        // points at a distinct initialized vector and an exclusively borrowed
        // writable payload. Their storage stays live for the synchronous call.
        let count = unsafe {
            libc::recvmmsg(
                socket.as_raw_fd(),
                messages.as_mut_ptr().cast(),
                slots.len() as libc::c_uint,
                libc::MSG_DONTWAIT | libc::MSG_TRUNC,
                ptr::null_mut(),
            )
        };
        if count >= 0 {
            let count = count as usize;
            for (slot, message) in slots[..count].iter_mut().zip(&messages) {
                // SAFETY: Each entry in the returned prefix was initialized before
                // the call, and the kernel wrote its datagram length.
                slot.length = unsafe { message.assume_init_ref() }.msg_len as usize;
            }
            return Ok(count);
        }

        let error = io::Error::last_os_error();
        match error.kind() {
            io::ErrorKind::Interrupted => continue,
            io::ErrorKind::WouldBlock => return Ok(0),
            _ => return Err(error),
        }
    }
}
