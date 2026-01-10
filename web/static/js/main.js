document.addEventListener('DOMContentLoaded', function() {
    if (window.location.pathname === '/events') {
        setInterval(() => location.reload(), 5000);
    }
    
    window.addEventListener('scroll', function() {
        const navbar = document.querySelector('.navbar');
        if (window.scrollY > 50) {
            navbar.style.background = 'rgba(44, 62, 80, 0.95)';
            navbar.style.backdropFilter = 'blur(10px)';
        } else {
            navbar.style.background = 'linear-gradient(135deg, #2c3e50 0%, #3498db 100%)';
        }
    });
});
